# Telecom Customer Churn Analysis — API-Driven Cloud-Native Solution (Group 31)

![Python](https://shields.io)
![Prefect](https://shields.io)
![Postman](https://shields.io)
![Scikit-Learn](https://shields.io)
![Tests](https://shields.io)

An end-to-end **Telecom Customer Churn Analysis** and **DataOps automation** project by **Group 31**, combining data preprocessing, exploratory data analysis (EDA), baseline machine learning, automated 2-minute scheduling via **Prefect Cloud**, and REST API integration tested via **Python Requests** and **Postman**.

> 🎥 **Project Walkthrough & Demo Video:** [Watch the Full Demo on Google Drive](https://google.com) *(Replace with your actual shared link)*

---

## 📑 Table of Contents
1. [Business Understanding & Problem Statement](#-business-understanding--problem-statement)
2. [System Architecture](#-system-architecture)
3. [Data Science & ML Workflow](#-data-science--ml-workflow)
4. [DataOps Automation & Monitoring (Prefect Cloud)](#-dataops-automation--monitoring-prefect-cloud)
5. [API Integration & Automated Testing](#-api-integration--automated-testing)
6. [Repository Structure](#-repository-structure)
7. [Prerequisites & Installation](#-prerequisites--installation)
8. [Configuration & Secrets Management](#-configuration--secrets-management)
9. [Usage & Execution Workflows](#-usage--execution-workflows)
10. [Troubleshooting](#-troubleshooting)
11. [Contributors & Conclusion](#-contributors--conclusion)

---

## 🎯 Business Understanding & Problem Statement

Customer churn is a critical challenge in telecommunications. This project investigates why customers leave and automates the analytical pipeline. Key drivers analyzed include:
- **Customer Tenure** and relationship duration
- **Monthly & Total Charges**
- **Contract Type** (Month-to-month vs. long-term)
- **Payment Method** (Electronic check vs. automatic billing)
- **Internet & Support Services** (Tech Support, Online Security)

---

## 🏗️ System Architecture

![API-driven Cloud Native Solutions – Architecture Diagram](figures/architecture_diagram.png)

The solution features three core layers:
1. **Data Pipeline (ML/EDA):** Processes the Kaggle Telco dataset across 13 automated tasks.
2. **Monitoring & Cloud Dashboard:** Tracks run history, status, and logs in Prefect Cloud and local JSON files.
3. **API Access Layer:** Interacts with Prefect Cloud REST APIs (`HTTP 200`, `201`) and validates tests via Python and Postman.

---

## 📊 Data Science & ML Workflow

* **Dataset:** Public Telco Customer Churn dataset from **Kaggle** (**7,043** records, **21** columns, `Churn` target).
* **Preprocessing:** Handled 11 missing values in `TotalCharges` via median imputation and applied **MinMaxScaler** / **StandardScaler** scaling.
* **Key EDA Findings:** ~26.54% overall churn rate; higher churn observed among month-to-month contracts, shorter tenure, higher monthly charges, and lack of technical support. Evaluated baseline **Logistic Regression** and **Random Forest** models.
* **Recommendations:** Push long-term contracts, target new users early, review high-charge tiers, enhance tech support, and encourage auto-pay.

---

## ⚙️ DataOps Automation & Monitoring (Prefect Cloud)

* **13-Task Modular Flow (`pipeline.py`):** Orchestrates preprocessing, analytics, and reporting.
* **Deployment:** `telco-churn-every-2-min` scheduled via cron `*/2 * * * *` using `flow.serve()`.
* **Observability:** Live tracking in Prefect Cloud alongside local activity logs and JSON histories.

---

## 🔌 API Integration & Automated Testing

Covers 8 Prefect Cloud REST API categories (flow info, deployments, flow runs, run stats, task runs, logs, artifacts, and triggering flow runs) via Python Requests and Postman.

| HTTP Status | Scenario Tested | Result |
| :--- | :--- | :--- |
| **`200 OK`** | Valid GET/POST queries (flows, deployments, logs, stats) | ✅ Passed |
| **`201 Created`** | Triggering a new deployment flow run | ✅ Passed |
| **`401 Unauthorized`** | Missing or invalid `PREFECT_API_KEY` | ✅ Passed |
| **`404 Not Found`** | Invalid resource or flow ID | ✅ Passed |
| **`422 Unprocessable Entity`** | Malformed JSON request body | ✅ Passed |
*(Total: **19/19 checks passed**)*

---

## 📁 Repository Structure

* `API_assignment_group_31.ipynb` — Full EDA, preprocessing, and ML notebook
* `pipeline.py` — Prefect flow and 2-minute cron deployment script
* `api_client.py` & `fill_report.py` — Python API client and automated report generator
* `Prefect_Cloud_API.postman_collection 1.json` & `Prefect_Cloud.postman_environment.json` — Postman test suites
* `api_outputs/`, `data/`, `logs/`, `figures/`, `outputs/` — Data, artifacts, logs, and diagrams

---

## 🛠️ Prerequisites & Installation

```bash
git clone https://github.com
cd api_driven_cloud_native_group_31
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\Activate.ps1
pip install prefect requests pandas numpy scikit-learn matplotlib seaborn jupyter
```

---

## 🔐 Configuration & Secrets Management

```bash
export PREFECT_API_KEY="pnu_your_prefect_cloud_api_key"
export PREFECT_API_URL="https://prefect.cloud<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
# Or run: prefect cloud login
```

---

## 🚀 Usage & Execution Workflows

1. **Start Prefect Pipeline:** `python pipeline.py`
2. **Run Python API Tests & Report:** `python api_client.py && python fill_report.py`
3. **Run Postman Collection:** Import JSON files into Postman, set environment variables, and run collection.
4. **Open Notebook:** `jupyter notebook API_assignment_group_31.ipynb`

---

## 🔧 Troubleshooting

* **`401 Unauthorized`**: Check or re-export `PREFECT_API_KEY`.
* **Flow not triggering**: Ensure `python pipeline.py` remains active in your terminal.
* **Broken image link**: Verify `figures/architecture_diagram.png` exists and is pushed to git.

---

## 👥 Contributors & Conclusion

Developed by **Group 31** as an integrated cloud-native data analysis, automation, monitoring, and API solution.

* **Repository:** [2025ab05010/api_driven_cloud_native_group_31](https://github.com)
