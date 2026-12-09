"""
Telco Customer Churn - DataOps pipeline (Assignment I, Objective 1.5)
AIMLCZG549 API-driven Cloud Native Solutions

Automates every pre-processing (1.3) and EDA (1.4) activity as a Prefect flow
and serves it as a Prefect Cloud deployment that runs every 2 minutes
(cron "*/2 * * * *"). Activity is logged in three places:
  * Prefect Cloud  - flow-run / task-run logs and artifacts (Cloud dashboard)
  * logs/pipeline_activity.log - human-readable activity log (rotating)
  * logs/run_history.jsonl     - one JSON record per pipeline run

Usage
    python pipeline.py run      # execute the flow once (ad-hoc run)
    python pipeline.py serve    # register deployment + run every 2 minutes

Prerequisites
    pip install -U prefect scikit-learn scipy matplotlib seaborn kagglehub
    export PREFECT_API_URL="https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
    export PREFECT_API_KEY="pnu_..."
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sys
import time
import urllib.request
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # headless rendering for scheduled runs
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy.stats import chi2_contingency, f_oneway, pointbiserialr  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.feature_selection import mutual_info_classif  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
from sklearn.model_selection import train_test_split  # noqa: E402
from sklearn.preprocessing import MinMaxScaler, StandardScaler  # noqa: E402

from prefect import flow, get_run_logger, task  # noqa: E402

try:  # Prefect 3.x - turn off input hashing for DataFrame arguments
    from prefect.cache_policies import NO_CACHE

    TASK_OPTS: dict = {"cache_policy": NO_CACHE}
except Exception:  # pragma: no cover - older Prefect
    TASK_OPTS = {}

try:
    from prefect.artifacts import create_markdown_artifact, create_table_artifact
except Exception:  # pragma: no cover
    create_markdown_artifact = create_table_artifact = None

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
FLOW_NAME = "telco-churn-dataops-pipeline"
DEPLOYMENT_NAME = "telco-churn-every-2-min"
SCHEDULE_CRON = "*/2 * * * *"  # every 2 minutes
KAGGLE_DATASET = "blastchar/telco-customer-churn"
CSV_NAME = "WA_Fn-UseC_-Telco-Customer-Churn.csv"
# Public mirror of the same IBM sample file (fallback when Kaggle is unreachable)
MIRROR_URL = (
    "https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/"
    "master/data/Telco-Customer-Churn.csv"
)

BASE_DIR = Path(os.environ.get("PIPELINE_HOME", Path(__file__).resolve().parent))
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "outputs"
LOG_DIR = BASE_DIR / "logs"
KEEP_RUN_FOLDERS = 10

TARGET = "Churn"
ID_COL = "customerID"
CONTINUOUS = ["tenure", "MonthlyCharges", "TotalCharges"]
EXPECTED_COLUMNS = [
    "customerID", "gender", "SeniorCitizen", "Partner", "Dependents", "tenure",
    "PhoneService", "MultipleLines", "InternetService", "OnlineSecurity",
    "OnlineBackup", "DeviceProtection", "TechSupport", "StreamingTV",
    "StreamingMovies", "Contract", "PaperlessBilling", "PaymentMethod",
    "MonthlyCharges", "TotalCharges", "Churn",
]
MIN_ROWS = 1000

# chart palette (validated categorical slots 1-2; recessive text/grid)
C_NO, C_YES = "#257de0", "#f47230"
C_TEXT, C_MUTED, C_GRID = "#191919", "#666666", "#e6e6e6"


# --------------------------------------------------------------------------- #
# Logging helpers
# --------------------------------------------------------------------------- #
def _activity_logger() -> logging.Logger:
    logger = logging.getLogger("telco_pipeline_activity")
    if not logger.handlers:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            LOG_DIR / "pipeline_activity.log", maxBytes=5_000_000, backupCount=3
        )
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def _run_label() -> str:
    try:
        from prefect.runtime import flow_run

        return flow_run.name or "local-run"
    except Exception:
        return "local-run"


def log(message: str, level: int = logging.INFO) -> None:
    """Send a message to the Prefect run logger (-> Cloud) and the local activity log."""
    try:
        get_run_logger().log(level, message)
    except Exception:  # outside a Prefect run context
        print(message)
    _activity_logger().log(level, f"[{_run_label()}] {message}")


def _records(df: pd.DataFrame, decimals: int = 4) -> list[dict]:
    """DataFrame -> JSON-safe list of dicts (for Prefect table artifacts / JSON logs)."""
    out = []
    for row in df.round(decimals).to_dict(orient="records"):
        clean = {}
        for k, v in row.items():
            if isinstance(v, np.generic):
                v = v.item()
            if isinstance(v, float) and np.isnan(v):
                v = None
            clean[str(k)] = v if isinstance(v, (int, float, str, bool, type(None))) else str(v)
        out.append(clean)
    return out


def _publish_table(key: str, df: pd.DataFrame, description: str) -> None:
    if create_table_artifact is None:
        return
    try:
        create_table_artifact(key=key, table=_records(df), description=description)
    except Exception as exc:  # artifacts are best-effort; never fail the run for them
        log(f"Could not publish table artifact '{key}': {exc}", logging.WARNING)


def _publish_markdown(key: str, markdown: str, description: str) -> None:
    if create_markdown_artifact is None:
        return
    try:
        create_markdown_artifact(key=key, markdown=markdown, description=description)
    except Exception as exc:
        log(f"Could not publish markdown artifact '{key}': {exc}", logging.WARNING)


# --------------------------------------------------------------------------- #
# 1.2  Data ingestion
# --------------------------------------------------------------------------- #
def _resolve_dataset(refresh: bool) -> tuple[Path, str]:
    """Return (csv_path, source_description). Order: env path -> cache -> Kaggle -> mirror."""
    env_path = os.environ.get("TELCO_CSV_PATH")
    if env_path and Path(env_path).exists():
        return Path(env_path), f"local file ({env_path})"

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cached = DATA_DIR / CSV_NAME
    if cached.exists() and not refresh:
        return cached, "local snapshot of Kaggle dataset"

    errors = []
    try:
        import kagglehub

        folder = Path(kagglehub.dataset_download(KAGGLE_DATASET))
        found = next(folder.rglob("*.csv"))
        shutil.copy(found, cached)
        return cached, f"Kaggle ({KAGGLE_DATASET}) via kagglehub"
    except Exception as exc:
        errors.append(f"kagglehub: {exc}")

    try:
        urllib.request.urlretrieve(MIRROR_URL, cached)
        return cached, "IBM public mirror of the Kaggle dataset"
    except Exception as exc:
        errors.append(f"mirror: {exc}")

    raise RuntimeError("Dataset could not be ingested -> " + " | ".join(errors))


@task(name="01-ingest-data", retries=2, retry_delay_seconds=10, **TASK_OPTS)
def ingest_data(refresh_source: bool = False) -> pd.DataFrame:
    t0 = time.perf_counter()
    path, source = _resolve_dataset(refresh_source)
    df = pd.read_csv(path)
    md5 = hashlib.md5(path.read_bytes()).hexdigest()
    log(
        f"[INGEST] {len(df):,} rows x {df.shape[1]} columns from {source} "
        f"(file={path.name}, md5={md5[:12]}, {time.perf_counter() - t0:.2f}s)"
    )
    return df


@task(name="02-validate-data", **TASK_OPTS)
def validate_data(df: pd.DataFrame) -> dict:
    missing_cols = sorted(set(EXPECTED_COLUMNS) - set(df.columns))
    if missing_cols:
        raise ValueError(f"Schema check failed - missing columns: {missing_cols}")
    if len(df) < MIN_ROWS:
        raise ValueError(f"Only {len(df)} rows ingested (< {MIN_ROWS})")
    result = {
        "rows": int(len(df)),
        "columns": int(df.shape[1]),
        "duplicate_rows": int(df.duplicated().sum()),
        "duplicate_customer_ids": int(df[ID_COL].duplicated().sum()),
    }
    log(f"[VALIDATE] schema OK (21 expected columns present) | {result}")
    return result


# --------------------------------------------------------------------------- #
# 1.3  Pre-processing
# --------------------------------------------------------------------------- #
@task(name="03-check-missing-values", **TASK_OPTS)
def check_missing_values(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    df = df.copy()
    text_cols = df.select_dtypes(exclude="number").columns
    blanks = {c: int(df[c].astype(str).str.strip().eq("").sum()) for c in text_cols}
    df[text_cols] = df[text_cols].replace(r"^\s*$", np.nan, regex=True)
    # TotalCharges is numeric data stored as text in the source file
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")
    report = pd.DataFrame(
        {
            "column": df.columns,
            "blank_strings": [blanks.get(c, 0) for c in df.columns],
            "missing_after_type_fix": df.isna().sum().values,
        }
    )
    report["missing_pct"] = (report["missing_after_type_fix"] / len(df) * 100).round(3)
    with_missing = report[report["missing_after_type_fix"] > 0]
    log(
        f"[MISSING] total missing cells={int(df.isna().sum().sum())}; "
        f"columns affected: {with_missing[['column', 'missing_after_type_fix']].to_dict('records')}"
    )
    if "TotalCharges" in with_missing["column"].values:
        zero_tenure = int(df.loc[df["TotalCharges"].isna(), "tenure"].eq(0).sum())
        log(f"[MISSING] {zero_tenure} of the missing TotalCharges rows have tenure = 0 (new customers)")
    _publish_table("telco-missing-values", report, "Missing value check (blank strings + NaN)")
    return df, report


@task(name="04-summary-statistics", **TASK_OPTS)
def summary_statistics(df: pd.DataFrame) -> dict:
    numeric = df.select_dtypes(include="number").describe().T
    numeric["skew"] = df.select_dtypes(include="number").skew()
    numeric = numeric.reset_index().rename(columns={"index": "feature"})
    categorical = (
        df.select_dtypes(exclude="number").drop(columns=[ID_COL]).describe().T
        .reset_index().rename(columns={"index": "feature"})
    )
    churn_rate = df[TARGET].eq("Yes").mean()
    log("[SUMMARY] numeric summary statistics:\n" + numeric.round(3).to_string(index=False))
    log("[SUMMARY] categorical summary:\n" + categorical.to_string(index=False))
    log(f"[SUMMARY] target '{TARGET}': churn rate = {churn_rate:.2%}")
    _publish_table("telco-summary-statistics", numeric, "Numeric summary statistics")
    return {"numeric": numeric, "categorical": categorical, "churn_rate": float(churn_rate)}


@task(name="05-impute-missing-values", **TASK_OPTS)
def impute_missing_values(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    df = df.copy()
    imputed = {}
    for col in df.select_dtypes(include="number").columns:
        n_missing = int(df[col].isna().sum())
        if n_missing:
            median = float(df[col].median())
            df[col] = df[col].fillna(median)
            imputed[col] = {"missing": n_missing, "strategy": "median", "value": round(median, 3)}
    for col in df.select_dtypes(exclude="number").columns:
        n_missing = int(df[col].isna().sum())
        if n_missing:
            mode = df[col].mode().iloc[0]
            df[col] = df[col].fillna(mode)
            imputed[col] = {"missing": n_missing, "strategy": "mode", "value": str(mode)}
    remaining = int(df.isna().sum().sum())
    log(f"[IMPUTE] imputed={imputed or 'nothing to impute'} | remaining missing cells={remaining}")
    return df, imputed


@task(name="06-report-data-types", **TASK_OPTS)
def report_data_types(df: pd.DataFrame) -> pd.DataFrame:
    dtypes = pd.DataFrame(
        {
            "column": df.columns,
            "dtype": df.dtypes.astype(str).values,
            "unique_values": df.nunique().values,
        }
    )
    log("[DTYPES]\n" + dtypes.to_string(index=False))
    _publish_table("telco-data-types", dtypes, "Column data types after type correction")
    return dtypes


@task(name="07-normalize-data", **TASK_OPTS)
def normalize_data(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    df = df.copy()
    minmax = MinMaxScaler().fit_transform(df[CONTINUOUS])
    zscore = StandardScaler().fit_transform(df[CONTINUOUS])
    rows = []
    for i, col in enumerate(CONTINUOUS):
        df[f"{col}_minmax"] = minmax[:, i]
        df[f"{col}_zscore"] = zscore[:, i]
        rows.append(
            {
                "feature": col,
                "raw_min": df[col].min(), "raw_max": df[col].max(), "raw_mean": df[col].mean(),
                "minmax_min": minmax[:, i].min(), "minmax_max": minmax[:, i].max(),
                "zscore_mean": zscore[:, i].mean(), "zscore_std": zscore[:, i].std(),
            }
        )
    report = pd.DataFrame(rows)
    log("[NORMALIZE] Min-Max [0,1] and Z-score scaling applied:\n" + report.round(3).to_string(index=False))
    _publish_table("telco-normalization", report, "Normalization check (Min-Max and Z-score)")
    return df, report


# --------------------------------------------------------------------------- #
# 1.4  Exploratory data analysis
# --------------------------------------------------------------------------- #
def _cramers_v(x: pd.Series, y: pd.Series) -> tuple[float, float]:
    table = pd.crosstab(x, y)
    chi2, p, _, _ = chi2_contingency(table)
    n = table.to_numpy().sum()
    k = min(table.shape) - 1
    return (float(np.sqrt(chi2 / (n * k))) if k > 0 else 0.0), float(p)


def _correlation_ratio(categories: pd.Series, values: pd.Series) -> float:
    """Eta - strength of association between a categorical and a numeric feature."""
    grand = values.mean()
    groups = values.groupby(categories, observed=True)
    ss_between = (groups.count() * (groups.mean() - grand) ** 2).sum()
    ss_total = ((values - grand) ** 2).sum()
    return float(np.sqrt(ss_between / ss_total)) if ss_total else 0.0


@task(name="08-correlation-analysis", **TASK_OPTS)
def correlation_analysis(df: pd.DataFrame) -> dict:
    y = df[TARGET].map({"Yes": 1, "No": 0})
    numeric = df[["SeniorCitizen"] + CONTINUOUS].assign(Churn=y)
    pearson = numeric.corr(method="pearson")
    spearman = numeric.corr(method="spearman")

    # numeric vs binary target -> point-biserial correlation
    pb_rows = []
    for c in CONTINUOUS:
        r, p = pointbiserialr(y, df[c])
        pb_rows.append({"feature": c, "point_biserial_r": float(r), "p_value": float(p)})
    pb = pd.DataFrame(pb_rows)
    # categorical vs target -> chi-square + Cramer's V
    categorical = [c for c in df.select_dtypes(exclude="number").columns if c not in (ID_COL, TARGET)]
    cv_rows = []
    for c in categorical + ["SeniorCitizen"]:
        v, p = _cramers_v(df[c], df[TARGET])
        cv_rows.append({"feature": c, "cramers_v": v, "chi2_p_value": p})
    cramers = pd.DataFrame(cv_rows).sort_values("cramers_v", ascending=False)
    # numeric vs categorical features -> correlation ratio (eta) + one-way ANOVA
    eta = pd.DataFrame(
        {num: {cat: _correlation_ratio(df[cat], df[num]) for cat in categorical} for num in CONTINUOUS}
    )
    anova_p = {
        f"{num}~{cat}": float(f_oneway(*[g.values for _, g in df.groupby(cat)[num]]).pvalue)
        for num, cat in [("MonthlyCharges", "InternetService"), ("tenure", "Contract")]
    }

    strongest = (
        pearson.where(np.triu(np.ones(pearson.shape, dtype=bool), k=1)).stack()
        .abs().sort_values(ascending=False).head(3)
    )
    log("[CORRELATION] Pearson matrix:\n" + pearson.round(3).to_string())
    log(f"[CORRELATION] strongest numeric pairs: {strongest.round(3).to_dict()}")
    log("[CORRELATION] point-biserial (numeric vs Churn):\n" + pb.round(4).to_string(index=False))
    log("[CORRELATION] Cramer's V top 8 (categorical vs Churn):\n"
        + cramers.head(8).round(4).to_string(index=False))
    log(f"[CORRELATION] ANOVA p-values: {anova_p}")
    _publish_table("telco-cramers-v", cramers, "Categorical association with Churn (Cramer's V)")
    return {"pearson": pearson, "spearman": spearman, "point_biserial": pb,
            "cramers_v": cramers, "eta": eta, "anova_p": anova_p}


@task(name="09-binning", **TASK_OPTS)
def binning_analysis(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    df = df.copy()
    df["tenure_group"] = pd.cut(
        df["tenure"], bins=[-1, 12, 24, 36, 48, 60, 72],
        labels=["0-12", "13-24", "25-36", "37-48", "49-60", "61-72"],
    )
    df["monthly_charge_band"] = pd.qcut(
        df["MonthlyCharges"], q=4, labels=["Low", "Medium", "High", "Very high"]
    )
    df["total_charge_bin"] = pd.cut(df["TotalCharges"], bins=5)
    churn = df[TARGET].eq("Yes")
    report = {}
    for col in ["tenure_group", "monthly_charge_band", "total_charge_bin"]:
        tbl = churn.groupby(df[col], observed=True).agg(customers="count", churn_rate="mean")
        tbl.index = tbl.index.astype(str)
        report[col] = tbl
        log(f"[BINNING] churn rate by {col}:\n" + tbl.round(3).to_string())
    return df, report


@task(name="10-encode-features", **TASK_OPTS)
def encode_features(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    data = df.drop(columns=[ID_COL])
    y = data.pop(TARGET).map({"Yes": 1, "No": 0}).astype(int)
    binary_cols = [c for c in data.select_dtypes(exclude="number").columns
                   if set(data[c].unique()) <= {"Yes", "No"}]
    for c in binary_cols:  # label encoding for Yes/No columns
        data[c] = data[c].map({"No": 0, "Yes": 1}).astype(int)
    data["gender"] = data["gender"].map({"Female": 0, "Male": 1}).astype(int)
    data["Contract"] = data["Contract"].map({"Month-to-month": 0, "One year": 1, "Two year": 2})
    # use the z-score columns for continuous features; drop raw/min-max duplicates
    data = data.drop(columns=CONTINUOUS + [f"{c}_minmax" for c in CONTINUOUS], errors="ignore")
    nominal = list(data.select_dtypes(exclude="number").columns)  # one-hot encoding
    X = pd.get_dummies(data, columns=nominal, dtype=int)
    log(
        f"[ENCODE] label-encoded {len(binary_cols) + 1} binary columns, ordinal-encoded Contract, "
        f"one-hot encoded {len(nominal)} nominal columns -> X shape {X.shape}"
    )
    return X, y


@task(name="11-feature-importance", **TASK_OPTS)
def feature_importance(X: pd.DataFrame, y: pd.Series) -> dict:
    X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, stratify=y, random_state=42)
    rf = RandomForestClassifier(
        n_estimators=200, max_depth=8, min_samples_leaf=5, class_weight="balanced",
        random_state=42, n_jobs=-1,
    ).fit(X_tr, y_tr)
    auc = float(roc_auc_score(y_te, rf.predict_proba(X_te)[:, 1]))
    discrete = [not c.endswith("_zscore") for c in X.columns]
    mi = mutual_info_classif(X, y, discrete_features=discrete, random_state=42)
    table = (
        pd.DataFrame({"feature": X.columns, "rf_importance": rf.feature_importances_,
                      "mutual_information": mi})
        .sort_values("rf_importance", ascending=False).reset_index(drop=True)
    )
    log("[FEATURES] top 10 features (Random Forest Gini importance):\n"
        + table.head(10).round(4).to_string(index=False))
    log(f"[FEATURES] hold-out ROC-AUC of validation model = {auc:.4f}")
    _publish_table("telco-feature-importance", table.head(15), "Top 15 features (RF + mutual information)")
    return {"table": table, "roc_auc": auc}


def _style(ax, title: str) -> None:
    ax.set_title(title, loc="left", fontsize=11, color=C_TEXT, fontweight="bold")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(C_GRID)
    ax.tick_params(colors=C_MUTED, labelsize=9)
    ax.yaxis.label.set_color(C_MUTED)
    ax.xaxis.label.set_color(C_MUTED)
    ax.grid(axis="y", color=C_GRID, linewidth=0.8)
    ax.set_axisbelow(True)


@task(name="12-generate-visualizations", **TASK_OPTS)
def generate_visualizations(df: pd.DataFrame, corr: dict, features: dict, run_dir: str) -> list[str]:
    out = Path(run_dir)
    out.mkdir(parents=True, exist_ok=True)
    files = []

    def save(fig, name):
        path = out / name
        fig.tight_layout()
        fig.savefig(path, dpi=110)
        plt.close(fig)
        files.append(str(path))

    # univariate - target
    counts = df[TARGET].value_counts().reindex(["No", "Yes"])
    fig, ax = plt.subplots(figsize=(5, 3.5))
    ax.bar(counts.index, counts.values, color=[C_NO, C_YES], width=0.55)
    for i, v in enumerate(counts.values):
        ax.text(i, v, f"{v:,}\n({v / counts.sum():.1%})", ha="center", va="bottom", fontsize=9, color=C_TEXT)
    ax.set_ylim(0, counts.max() * 1.25)
    _style(ax, "Churn distribution")
    save(fig, "01_target_distribution.png")

    # univariate - numeric histograms
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.5))
    for ax, col in zip(axes, CONTINUOUS, strict=True):
        ax.hist(df[col], bins=30, color=C_NO, edgecolor="white", linewidth=0.6)
        ax.set_xlabel(col)
        _style(ax, f"{col} distribution")
    save(fig, "02_numeric_histograms.png")

    # correlation heatmap
    pearson = corr["pearson"]
    fig, ax = plt.subplots(figsize=(5.5, 4.5))
    diverging = LinearSegmentedColormap.from_list(
        "div", ["#1757ac", "#84b9f3", "#efefef", "#f39a9a", "#c62f30"])
    im = ax.imshow(pearson.values, cmap=diverging, vmin=-1, vmax=1)
    ax.set_xticks(range(len(pearson)), pearson.columns, rotation=45, ha="right")
    ax.set_yticks(range(len(pearson)), pearson.index)
    for i in range(len(pearson)):
        for j in range(len(pearson)):
            value = pearson.iat[i, j]
            ax.text(j, i, f"{value:.2f}", ha="center", va="center", fontsize=8,
                    color="white" if abs(value) > 0.6 else C_TEXT)
    fig.colorbar(im, ax=ax, shrink=0.8)
    ax.set_title("Pearson correlation", loc="left", fontsize=11, fontweight="bold")
    save(fig, "03_correlation_heatmap.png")

    # bivariate - churn rate by key categoricals
    cats = ["Contract", "InternetService", "PaymentMethod"]
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
    for ax, col in zip(axes, cats, strict=True):
        rate = df[TARGET].eq("Yes").groupby(df[col]).mean().sort_values()
        ax.barh([s.replace(" (automatic)", " (auto)") for s in rate.index], rate.values, color=C_YES, height=0.55)
        for i, v in enumerate(rate.values):
            ax.text(v, i, f" {v:.0%}", va="center", fontsize=9, color=C_TEXT)
        ax.set_xlim(0, max(rate.max() * 1.3, 0.1))
        ax.set_xlabel("churn rate")
        _style(ax, f"Churn rate by {col}")
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color=C_GRID)
    save(fig, "04_churn_rate_by_category.png")

    # bivariate - numeric vs churn
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.6))
    for ax, col in zip(axes, CONTINUOUS, strict=True):
        data = [df.loc[df[TARGET] == k, col] for k in ("No", "Yes")]
        bp = ax.boxplot(data, patch_artist=True, widths=0.5, medianprops={"color": C_TEXT})
        ax.set_xticks([1, 2], ["No", "Yes"])
        for patch, colr in zip(bp["boxes"], [C_NO, C_YES], strict=True):
            patch.set_facecolor(colr)
            patch.set_alpha(0.85)
        ax.set_xlabel("Churn")
        _style(ax, f"{col} by churn")
    save(fig, "05_numeric_vs_churn.png")

    # feature importance
    top = features["table"].head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.barh(top["feature"], top["rf_importance"], color=C_NO, height=0.6)
    ax.set_xlabel("Random Forest importance")
    _style(ax, "Top 15 features")
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=C_GRID)
    save(fig, "06_feature_importance.png")

    log(f"[VISUALIZE] {len(files)} charts written to {out}")
    return files


# --------------------------------------------------------------------------- #
# Monitoring / run summary
# --------------------------------------------------------------------------- #
@task(name="13-publish-run-summary", **TASK_OPTS)
def publish_run_summary(summary: dict, corr: dict, bins: dict, features: dict) -> dict:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with open(LOG_DIR / "run_history.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(summary) + "\n")

    top_feats = features["table"].head(10)
    cv = corr["cramers_v"].head(5)
    tenure = bins["tenure_group"]
    md = [
        f"# Telco churn pipeline run - {summary['run_name']}",
        f"*Finished {summary['finished_at_utc']} UTC in {summary['duration_seconds']} s*",
        "",
        "| Metric | Value |", "|---|---|",
        f"| Rows ingested | {summary['rows']:,} |",
        f"| Columns | {summary['columns']} |",
        f"| Missing cells found | {summary['missing_cells_found']} |",
        f"| Values imputed | {summary['values_imputed']} |",
        f"| Churn rate | {summary['churn_rate']:.2%} |",
        f"| Encoded feature count | {summary['encoded_features']} |",
        f"| Validation ROC-AUC | {summary['roc_auc']:.4f} |",
        "",
        "## Top features (Random Forest)",
        "| Rank | Feature | Importance |", "|---|---|---|",
        *[f"| {i + 1} | {r.feature} | {r.rf_importance:.4f} |" for i, r in enumerate(top_feats.itertuples())],
        "",
        "## Strongest categorical associations with churn (Cramer's V)",
        "| Feature | Cramer's V |", "|---|---|",
        *[f"| {r.feature} | {r.cramers_v:.3f} |" for r in cv.itertuples()],
        "",
        "## Churn rate by tenure group",
        "| Tenure (months) | Customers | Churn rate |", "|---|---|---|",
        *[f"| {idx} | {int(r.customers):,} | {r.churn_rate:.1%} |" for idx, r in tenure.iterrows()],
    ]
    _publish_markdown("telco-pipeline-run-report", "\n".join(md), "Per-run DataOps summary")
    log(f"[SUMMARY] run summary appended to {LOG_DIR / 'run_history.jsonl'}")
    return summary


def _prune_old_runs() -> None:
    runs = sorted((OUTPUT_DIR / "runs").glob("*"))
    for old in runs[:-KEEP_RUN_FOLDERS]:
        shutil.rmtree(old, ignore_errors=True)


def _flow_run_name() -> str:
    return f"telco-run-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}"


# --------------------------------------------------------------------------- #
# Flow
# --------------------------------------------------------------------------- #
@flow(
    name=FLOW_NAME,
    flow_run_name=_flow_run_name,
    description="Automated pre-processing (1.3) and EDA (1.4) for the Telco churn dataset.",
    log_prints=True,
    timeout_seconds=600,
)
def telco_churn_pipeline(refresh_source: bool = False, generate_charts: bool = True) -> dict:
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    run_name = _run_label()
    log(f"==== {FLOW_NAME} started ({run_name}) | schedule '{SCHEDULE_CRON}' ====")

    raw = ingest_data(refresh_source)
    quality = validate_data(raw)

    # 1.3 pre-processing
    typed, missing_report = check_missing_values(raw)
    stats = summary_statistics(typed)
    clean, imputed = impute_missing_values(typed)
    report_data_types(clean)
    normalized, _ = normalize_data(clean)

    # 1.4 EDA
    corr = correlation_analysis(clean)
    binned, bins = binning_analysis(clean)
    X, y = encode_features(normalized)
    features = feature_importance(X, y)
    charts = []
    if generate_charts:
        run_dir = OUTPUT_DIR / "runs" / run_name
        charts = generate_visualizations(binned, corr, features, str(run_dir))
        latest = OUTPUT_DIR / "latest"
        shutil.rmtree(latest, ignore_errors=True)
        shutil.copytree(run_dir, latest)
        _prune_old_runs()

    summary = {
        "run_name": run_name,
        "started_at_utc": started.strftime("%Y-%m-%d %H:%M:%S"),
        "finished_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "duration_seconds": round(time.perf_counter() - t0, 2),
        "rows": quality["rows"],
        "columns": quality["columns"],
        "duplicate_rows": quality["duplicate_rows"],
        "missing_cells_found": int(missing_report["missing_after_type_fix"].sum()),
        "values_imputed": int(sum(v["missing"] for v in imputed.values())),
        "churn_rate": round(stats["churn_rate"], 4),
        "encoded_features": int(X.shape[1]),
        "roc_auc": round(features["roc_auc"], 4),
        "top_features": features["table"]["feature"].head(5).tolist(),
        "charts": len(charts),
    }
    publish_run_summary(summary, corr, bins, features)
    log(f"==== pipeline finished in {summary['duration_seconds']} s | {summary} ====")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Telco churn DataOps pipeline")
    parser.add_argument("mode", choices=["run", "serve"], nargs="?", default="serve")
    args = parser.parse_args()
    if args.mode == "run":
        telco_churn_pipeline()
    else:
        # Registers/updates the deployment on Prefect Cloud and polls for runs
        # every few seconds; the cron schedule creates a run every 2 minutes.
        telco_churn_pipeline.serve(
            name=DEPLOYMENT_NAME,
            cron=SCHEDULE_CRON,
            tags=["assignment-1", "dataops", "telco-churn"],
            description="Runs pre-processing + EDA on the Telco churn dataset every 2 minutes.",
            version="1.0.0",
        )


if __name__ == "__main__":
    sys.exit(main())
