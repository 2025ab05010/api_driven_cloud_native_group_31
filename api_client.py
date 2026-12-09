"""
Objective 2 - API access to the application's details (Prefect Cloud REST API)
AIMLCZG549 API-driven Cloud Native Solutions - Assignment I

3.1  Retrieves key application details through Prefect's built-in REST API
     (flow, deployment + schedule, flow runs, task runs, logs, artifacts, workspace).
3.2  Displays the details as readable tables (at least four are required).
3.3  Tests each API call: asserts the expected HTTP status code (200 / 201 /
     401 / 404 / 422), measures latency, and writes a test report plus raw
     request/response samples that can be pasted into the API documentation.

Usage
    export PREFECT_API_URL="https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
    export PREFECT_API_KEY="pnu_..."
    python api_client.py                 # details + tests
    python api_client.py --trigger-run   # also creates an ad-hoc flow run (HTTP 201)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

FLOW_NAME = "telco-churn-dataops-pipeline"
DEPLOYMENT_NAME = "telco-churn-every-2-min"
ARTIFACT_KEYS = [
    "telco-pipeline-run-report", "telco-summary-statistics", "telco-missing-values", "telco-data-types",
    "telco-normalization", "telco-cramers-v", "telco-feature-importance",
]
OUT_DIR = Path(os.environ.get("API_OUTPUT_DIR", Path(__file__).resolve().parent / "api_outputs"))
TIMEOUT = 30
LOG_LEVELS = {10: "DEBUG", 20: "INFO", 30: "WARNING", 40: "ERROR", 50: "CRITICAL"}


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
def load_settings() -> tuple[str, str]:
    """PREFECT_API_URL / PREFECT_API_KEY from env, else from the active Prefect profile."""
    url, key = os.environ.get("PREFECT_API_URL"), os.environ.get("PREFECT_API_KEY")
    if not (url and key):
        try:
            from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL

            url = url or PREFECT_API_URL.value()
            key = key or PREFECT_API_KEY.value()
        except Exception:
            pass
    if not (url and key):
        sys.exit("Set PREFECT_API_URL and PREFECT_API_KEY (see README) before running.")
    return url.rstrip("/"), key


class PrefectAPI:
    """Thin wrapper around the Prefect REST API that records every call."""

    def __init__(self, api_url: str, api_key: str):
        self.api_url = api_url
        self.api_key = api_key
        self.session = requests.Session()
        self.session.headers.update(
            {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        )
        self.calls: list[dict] = []

    def request(self, name: str, method: str, path: str, body: dict | None = None,
                expected: int | tuple = 200, base: str | None = None, headers: dict | None = None):
        url = f"{base or self.api_url}{path}"
        started = time.perf_counter()
        resp = self.session.request(method, url, json=body, timeout=TIMEOUT, headers=headers)
        elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
        allowed = expected if isinstance(expected, tuple) else (expected,)
        try:
            payload = resp.json()
        except ValueError:
            payload = resp.text
        self.calls.append(
            {
                "name": name, "method": method, "url": url, "request_body": body,
                "expected_status": "/".join(map(str, allowed)), "status": resp.status_code,
                "passed": resp.status_code in allowed, "elapsed_ms": elapsed_ms,
                "response": payload,
            }
        )
        mark = "PASS" if resp.status_code in allowed else "FAIL"
        print(f"  [{mark}] {method:<4} {path:<52} -> {resp.status_code} "
              f"(expected {'/'.join(map(str, allowed))}, {elapsed_ms} ms)")
        return resp.status_code, payload


# --------------------------------------------------------------------------- #
# 3.1 / 3.2  Retrieve and display application details
# --------------------------------------------------------------------------- #
def show(title: str, df: pd.DataFrame) -> None:
    print(f"\n=== {title} ===")
    if df.empty:
        print("(no records)")
    else:
        with pd.option_context("display.max_columns", 20, "display.width", 200,
                               "display.max_colwidth", 60):
            print(df.astype(object).where(df.notna(), "-").to_string(index=False))


def _fmt_time(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M:%S UTC")
    except ValueError:
        return value


def get_details(api: PrefectAPI) -> dict:
    details: dict = {}

    # Detail 1 - Flow
    _, flows = api.request("Read flows (filter by name)", "POST", "/flows/filter",
                           {"flows": {"name": {"any_": [FLOW_NAME]}}, "limit": 5})
    if not flows:
        sys.exit(f"Flow '{FLOW_NAME}' not found - run pipeline.py first.")
    flow = flows[0]
    api.request("Read flow by id", "GET", f"/flows/{flow['id']}")
    details["flow"] = pd.DataFrame([{
        "flow_id": flow["id"], "flow_name": flow["name"],
        "created": _fmt_time(flow.get("created")), "tags": ", ".join(flow.get("tags") or []),
    }])

    # Detail 2 - Deployment + schedule
    _, deps = api.request("Read deployments of the flow", "POST", "/deployments/filter",
                          {"flows": {"id": {"any_": [flow["id"]]}}, "limit": 10})
    dep = next((d for d in deps if d["name"] == DEPLOYMENT_NAME), deps[0] if deps else None)
    if dep is None:
        sys.exit("No deployment found - start `python pipeline.py serve` first.")
    api.request("Read deployment by name", "GET", f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}")
    schedules = dep.get("schedules") or []
    cron = ", ".join(
        (s.get("schedule") or {}).get("cron") or str((s.get("schedule") or {}).get("interval"))
        for s in schedules
    ) or "none"
    details["deployment"] = pd.DataFrame([{
        "deployment_id": dep["id"], "deployment_name": dep["name"], "status": dep.get("status"),
        "schedule (cron)": cron, "paused": dep.get("paused"),
        "schedule_active": all(s.get("active", True) for s in schedules) if schedules else None,
        "version": dep.get("version"), "entrypoint": dep.get("entrypoint"),
        "work_pool": dep.get("work_pool_name") or "served process (flow.serve)",
        "last_polled": _fmt_time(dep.get("last_polled")),
        "tags": ", ".join(dep.get("tags") or []),
    }])

    # Detail 3 - Flow runs: execution history (start time already passed) + next scheduled runs.
    # Prefect Cloud pre-creates ~60 future runs, so the two are queried separately.
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _, runs = api.request("Read recent flow runs", "POST", "/flow_runs/filter", {
        "flow_runs": {"deployment_id": {"any_": [dep["id"]]}, "expected_start_time": {"before_": now_iso}},
        "sort": "EXPECTED_START_TIME_DESC", "limit": 15,
    })
    details["flow_runs"] = pd.DataFrame([{
        "flow_run_name": r["name"], "state": r.get("state_name"),
        "expected_start": _fmt_time(r.get("expected_start_time")),
        "start_time": _fmt_time(r.get("start_time")),
        "duration_s": round(r.get("total_run_time") or 0, 2),
    } for r in runs])
    _, upcoming = api.request("Read upcoming scheduled runs", "POST", "/flow_runs/filter", {
        "flow_runs": {"deployment_id": {"any_": [dep["id"]]}, "expected_start_time": {"after_": now_iso}},
        "sort": "EXPECTED_START_TIME_ASC", "limit": 5,
    })
    details["upcoming_runs"] = pd.DataFrame([{
        "flow_run_name": r["name"], "state": r.get("state_name"),
        "scheduled_for": _fmt_time(r.get("expected_start_time")),
    } for r in upcoming])

    # Detail 4 - Run statistics (counts by state)
    counts = {}
    for state in ["COMPLETED", "FAILED", "SCHEDULED", "RUNNING", "CRASHED"]:
        _, n = api.request(f"Count {state.lower()} flow runs", "POST", "/flow_runs/count", {
            "flow_runs": {"deployment_id": {"any_": [dep["id"]]},
                          "state": {"type": {"any_": [state]}}},
        })
        counts[state] = n
    finished = counts["COMPLETED"] + counts["FAILED"] + counts["CRASHED"]
    details["run_statistics"] = pd.DataFrame([{
        **counts,
        "success_rate": f"{counts['COMPLETED'] / finished:.1%}" if finished else "n/a",
    }])

    # Detail 5 - Task runs of the latest completed flow run
    latest = next((r for r in runs if r.get("state_type") == "COMPLETED"), None)
    if latest:
        _, tasks = api.request("Read task runs of latest run", "POST", "/task_runs/filter", {
            "task_runs": {"flow_run_id": {"any_": [latest["id"]]}},
            "sort": "EXPECTED_START_TIME_ASC", "limit": 50,
        })
        details["task_runs"] = pd.DataFrame([{
            "task": t["name"], "state": t.get("state_name"),
            "duration_s": round(t.get("total_run_time") or 0, 3),
        } for t in tasks])

        # Detail 6 - Logs of the latest run
        _, logs = api.request("Read logs of latest run", "POST", "/logs/filter", {
            "logs": {"flow_run_id": {"any_": [latest["id"]]}},
            "sort": "TIMESTAMP_ASC", "limit": 200,
        })
        details["logs"] = pd.DataFrame([{
            "timestamp": _fmt_time(lg.get("timestamp")),
            "level": LOG_LEVELS.get(lg.get("level"), lg.get("level")),
            "message": (lg.get("message") or "").splitlines()[0][:110],
        } for lg in logs])

    # Detail 7 - Artifacts published by the pipeline
    _, artifacts = api.request("Read latest artifacts", "POST", "/artifacts/latest/filter", {
        "artifacts": {"key": {"any_": ARTIFACT_KEYS}}, "limit": 20,
    })
    if isinstance(artifacts, list) and not artifacts:  # fall back to the full artifact list
        _, artifacts = api.request("Read artifacts (all versions)", "POST", "/artifacts/filter", {
            "artifacts": {"key": {"any_": ARTIFACT_KEYS}}, "sort": "CREATED_DESC", "limit": 20,
        })
    if isinstance(artifacts, list) and artifacts:
        details["artifacts"] = pd.DataFrame([{
            "key": a.get("key"), "type": a.get("type"),
            "description": a.get("description"), "updated": _fmt_time(a.get("updated")),
        } for a in artifacts])

    details["_ids"] = {"flow_id": flow["id"], "deployment_id": dep["id"]}
    return details


# --------------------------------------------------------------------------- #
# 3.3  API testing - positive and negative cases
# --------------------------------------------------------------------------- #
def run_negative_tests(api: PrefectAPI) -> None:
    missing = "00000000-0000-0000-0000-000000000000"
    api.request("Unknown flow id returns 404", "GET", f"/flows/{missing}", expected=404)
    api.request("Unknown deployment id returns 404", "GET", f"/deployments/{missing}", expected=404)
    api.request("Invalid body returns 422", "POST", "/flow_runs/filter",
                {"limit": "not-a-number"}, expected=422)
    # Prefect Cloud rejects a bad key with 401 Unauthorized (403 for a key without workspace access)
    api.request("Invalid API key is rejected (401)", "POST", "/flows/filter", {"limit": 1},
                expected=(401, 403), headers={"Authorization": "Bearer invalid_key_for_testing"})


def trigger_run(api: PrefectAPI, deployment_id: str) -> None:
    api.request("Create ad-hoc flow run from deployment", "POST",
                f"/deployments/{deployment_id}/create_flow_run",
                {"name": f"api-triggered-{datetime.now(timezone.utc):%H%M%S}",
                 "tags": ["triggered-via-api"]}, expected=201)


def write_reports(api: PrefectAPI, details: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    safe_calls = [{**c, "url": c["url"].replace(api.api_key, "***")} for c in api.calls]
    (OUT_DIR / "api_calls.json").write_text(json.dumps(safe_calls, indent=2, default=str))
    for name, df in details.items():
        if isinstance(df, pd.DataFrame) and not df.empty:
            df.to_csv(OUT_DIR / f"detail_{name}.csv", index=False)

    passed = sum(c["passed"] for c in api.calls)
    lines = [
        "# Prefect Cloud API - test report", "",
        f"Generated: {stamp}  ",
        f"Base URL: `{api.api_url}`  ",
        f"Result: **{passed}/{len(api.calls)} checks passed**", "",
        "| # | Test case | Method | Endpoint | Expected | Actual | Result | Time (ms) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for i, c in enumerate(api.calls, 1):
        endpoint = c["url"].replace(api.api_url, "")
        lines.append(
            f"| {i} | {c['name']} | {c['method']} | `{endpoint}` | {c['expected_status']} | "
            f"{c['status']} | {'PASS' if c['passed'] else 'FAIL'} | {c['elapsed_ms']} |"
        )
    lines += ["", "## Sample requests and responses", ""]
    for c in api.calls:
        sample = c["response"][:2] if isinstance(c["response"], list) else c["response"]
        lines += [
            f"### {c['name']}",
            f"`{c['method']} {c['url'].replace(api.api_url, '{{PREFECT_API_URL}}')}` -> **{c['status']}**",
            "", "Request body:", "```json", json.dumps(c["request_body"], indent=2), "```",
            "Response (first records, truncated):", "```json",
            json.dumps(sample, indent=2, default=str)[:1500], "```", "",
        ]
    (OUT_DIR / "API_Test_Report.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"\nReports written to {OUT_DIR}/ (API_Test_Report.md, api_calls.json, detail_*.csv)")
    print(f"API checks passed: {passed}/{len(api.calls)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Prefect Cloud API access for the Telco pipeline")
    parser.add_argument("--trigger-run", action="store_true", help="also create a flow run (HTTP 201)")
    args = parser.parse_args()

    api = PrefectAPI(*load_settings())
    print(f"Prefect API: {api.api_url}\n\nCalling APIs:")
    details = get_details(api)
    if args.trigger_run:
        trigger_run(api, details["_ids"]["deployment_id"])
    run_negative_tests(api)

    titles = {
        "flow": "1. Flow details", "deployment": "2. Deployment & schedule",
        "flow_runs": "3. Recent flow runs", "upcoming_runs": "3b. Next scheduled runs (every 2 minutes)",
        "run_statistics": "4. Run statistics by state",
        "task_runs": "5. Task runs of latest completed run", "logs": "6. Logs of latest completed run",
        "artifacts": "7. Artifacts published by the pipeline",
    }
    for key, title in titles.items():
        if key in details:
            show(title, details[key])
    write_reports(api, details)
    return 0 if all(c["passed"] for c in api.calls) else 1


if __name__ == "__main__":
    sys.exit(main())
