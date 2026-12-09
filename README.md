# API-Driven Cloud-Native Pipeline — Group 31

![Python](https://shields.io)
![Prefect](https://shields.io)
![Postman](https://shields.io)
![Jupyter](https://shields.io)

An end-to-end, cloud-native data engineering and automated API testing suite built with **Python**, **Prefect Cloud**, and **Postman**. This project demonstrates programmatic REST API orchestration, automated cron scheduling, telemetry logging, exploratory data analysis (EDA), and automated test report generation.

> 🎥 **Project Walkthrough & Demo Video:** [Watch the Full Demo on Google Drive](https://google.com) *(Replace with your actual shared link)*

---

## 📑 Table of Contents
1. [Project Overview](#-project-overview)
2. [System Architecture](#-system-architecture)
3. [Repository Structure](#-repository-structure)
4. [Prerequisites & Installation](#-prerequisites--installation)
5. [Configuration & Secrets Management](#-configuration--secrets-management)
6. [Usage & Execution Workflows](#-usage--execution-workflows)
   - [1. Running the Python API Client & Report Generator](#1-running-the-python-api-client--report-generator)
   - [2. Executing & Deploying the Prefect Flow](#2-executing--deploying-the-prefect-flow)
   - [3. Running Automated API Tests in Postman](#3-running-automated-api-tests-in-postman)
   - [4. Exploring the Jupyter Notebook](#4-exploring-the-jupyter-notebook)
7. [Outputs & Artifacts](#-outputs--artifacts)
8. [Troubleshooting](#-troubleshooting)
9. [Contributors](#-contributors)

---

## 🎯 Project Overview

Modern cloud-native applications rely heavily on resilient API integrations and observable data pipelines. This repository implements a complete workflow for **Group 31**, covering:
- **Automated API Client (`api_client.py`):** Handles HTTP requests, retries, payload validation, response timing, and structured telemetry capture.
- **13-Task Prefect Workflow (`pipeline.py`):** Orchestrates data extraction, transformation, validation, storage, and reporting on an automated cron schedule via Prefect Cloud.
- **Automated Documentation (`fill_report.py`):** Parses raw JSON execution logs (`api_calls.json`) and dynamically populates a Markdown test report (`API_Test_Report.md`).
- **Contract & Integration Testing (Postman):** Validates endpoint status codes, response schemas, latency thresholds, and environment variable injection without exposing API keys.
- **Exploratory Data Analysis (`API_assignment_group_31.ipynb`):** Visualizes pipeline run histories, API latency distributions, and extracted datasets.

---

## 🏗️ System Architecture

```text
┌────────────────────┐      ┌─────────────────────────┐      ┌──────────────────────┐
│  External / Cloud  │─────▶│     api_client.py       │─────▶│    api_outputs/      │
│    REST APIs       │◀─────│ (Requests & Telemetry)  │      │ - api_calls.json     │
└────────────────────┘      └───────────┬─────────────┘      │ - detail_*.csv       │
                                        │                    └──────────┬───────────┘
                                        ▼                               │
┌────────────────────┐      ┌─────────────────────────┐                 ▼
│   Prefect Cloud    │◀────▶│      pipeline.py        │      ┌──────────────────────┐
│ (Cron & Monitoring)│      │  (13-Task Orchestrator) │      │    fill_report.py    │
└────────────────────┘      └───────────┬─────────────┘      │ - API_Test_Report.md │
                                        │                    └──────────────────────┘
                                        ▼
                            ┌─────────────────────────┐
                            │   Analysis & Visuals    │
                            │ - Jupyter Notebook      │
                            │ - logs/ & figures/      │
                            └─────────────────────────┘
```

---

## 📁 Repository Structure

| File / Directory | Type | Description |
| :--- | :--- | :--- |
| `API_assignment_group_31.ipynb` | Notebook | Complete Jupyter Notebook containing end-to-end code, execution outputs, and EDA visualizations. |
| `pipeline.py` | Script | Main Prefect orchestration flow defining **13 modular tasks** and the automated **cron schedule**. |
| `api_client.py` | Script | Core Python API client and automated test runner that executes requests and records metrics. |
| `fill_report.py` | Script | Utility script that transforms raw API execution logs into a formatted Markdown summary report. |
| `Prefect_Cloud_API.postman_collection 1.json` | Config | Exported Postman v2.1 collection containing API requests and automated JavaScript test assertions. |
| `Prefect_Cloud.postman_environment.json` | Config | Postman environment template containing required variable keys (sanitized with no hardcoded secrets). |
| `api_outputs/` | Directory | Stores generated test artifacts: `API_Test_Report.md`, `api_calls.json`, and `detail_*.csv`. |
| `data/` | Directory | Contains raw and processed datasets ingested or produced during pipeline execution. |
| `logs/` | Directory | Stores timestamped execution logs and Prefect run history records. |
| `figures/` & `figures.zip` | Directory / Archive | High-resolution charts and plots generated from exploratory data analysis (also archived as `.zip`). |
| `outputs/` | Directory | Supplementary pipeline output files and intermediate artifacts. |

---

## ⚙️ Prerequisites & Installation

### 1. System Requirements
- **Python:** Version `3.10` or higher
- **Prefect Account:** A free or team workspace on [Prefect Cloud](https://prefect.cloud)
- **Postman:** Desktop app or Web client (for running collection tests)
- **Git:** For cloning and version control

### 2. Clone the Repository
```bash
git clone https://github.com
cd api_driven_cloud_native_group_31
```

### 3. Create a Virtual Environment
```bash
# Create virtual environment
python -m venv .venv

# Activate on macOS / Linux
source .venv/bin/activate

# Activate on Windows (PowerShell)
.venv\Scripts\Activate.ps1
```

### 4. Install Dependencies
```bash
pip install --upgrade pip
pip install prefect requests pandas numpy matplotlib seaborn jupyter ipykernel
```

---

## 🔐 Configuration & Secrets Management

> ⚠️ **Security Note:** Never commit API keys, bearer tokens, or workspace secrets to version control. The Postman environment file in this repository intentionally contains variable placeholders only.

Set up your environment variables locally before running the scripts:

### Linux / macOS
```bash
export PREFECT_API_KEY="pnu_your_prefect_cloud_api_key"
export PREFECT_API_URL="https://prefect.cloud<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
```

### Windows (PowerShell)
```powershell
$env:PREFECT_API_KEY="pnu_your_prefect_cloud_api_key"
$env:PREFECT_API_URL="https://prefect.cloud<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
```

Alternatively, authenticate interactively via the Prefect CLI:
```bash
prefect cloud login
```

---

## 🚀 Usage & Execution Workflows

### 1. Running the Python API Client & Report Generator
Execute the standalone API test runner to hit the configured endpoints, record response metrics, and generate the Markdown report:
```bash
# Step 1: Run API tests and output JSON/CSV telemetry to api_outputs/
python api_client.py

# Step 2: Populate the human-readable test report
python fill_report.py
```

### 2. Executing & Deploying the Prefect Flow
You can run the 13-task pipeline locally for immediate testing or serve it with its configured cron schedule:
```bash
# Run a single local execution of the 13-task flow
python pipeline.py

# Inspect Prefect deployment status and scheduled runs
prefect deployment ls
```
*(Monitor real-time task states, retries, and logs directly from your Prefect Cloud dashboard.)*

### 3. Running Automated API Tests in Postman
1. Open **Postman** and click **Import**.
2. Upload both JSON files from the root directory:
   - `Prefect_Cloud_API.postman_collection 1.json`
   - `Prefect_Cloud.postman_environment.json`
3. Select the **Prefect Cloud** environment from the top-right dropdown.
4. Populate the `Current Value` fields for your API key, account ID, and workspace ID.
5. Click **Run collection** on the imported collection to execute all requests and view automated test pass/fail results.

### 4. Exploring the Jupyter Notebook
Launch Jupyter to inspect the step-by-step implementation, inline outputs, and EDA charts:
```bash
jupyter notebook API_assignment_group_31.ipynb
```

---

## 📊 Outputs & Artifacts

Running the pipeline and test scripts produces the following artifacts:
- **`api_outputs/API_Test_Report.md`:** Summarized pass/fail status, HTTP status codes, and response latency benchmarks.
- **`api_outputs/api_calls.json`:** Complete structured trace of request headers, payloads, timestamps, and responses.
- **`api_outputs/detail_*.csv`:** Tabular breakdowns of granular API data used for downstream analytics.
- **`figures/`:** Saved PNG/SVG visualizations covering API performance trends and data distributions.
- **`logs/`:** Detailed runtime logs for debugging and auditability.

---

## 🛠️ Troubleshooting

