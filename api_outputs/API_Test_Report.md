# Prefect Cloud API - test report

Generated: 2026-12-08 01:28:54 UTC  
Base URL: `https://api.prefect.cloud/api/accounts/12b78a30-b0a6-4170-b1c2-54972e90a911/workspaces/5ac4202d-9f75-45b3-a060-fad6ad29027b`  
Result: **17/17 checks passed**

| # | Test case | Method | Endpoint | Expected | Actual | Result | Time (ms) |
|---|---|---|---|---|---|---|---|
| 1 | Read flows (filter by name) | POST | `/flows/filter` | 200 | 200 | PASS | 455.0 |
| 2 | Read flow by id | GET | `/flows/8fd48415-1921-42c5-847b-3f2ce63be81a` | 200 | 200 | PASS | 327.8 |
| 3 | Read deployments of the flow | POST | `/deployments/filter` | 200 | 200 | PASS | 372.0 |
| 4 | Read deployment by name | GET | `/deployments/name/telco-churn-dataops-pipeline/telco-churn-every-2-min` | 200 | 200 | PASS | 344.2 |
| 5 | Read recent flow runs | POST | `/flow_runs/filter` | 200 | 200 | PASS | 763.6 |
| 6 | Read upcoming scheduled runs | POST | `/flow_runs/filter` | 200 | 200 | PASS | 358.8 |
| 7 | Count completed flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 357.3 |
| 8 | Count failed flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 379.0 |
| 9 | Count scheduled flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 349.0 |
| 10 | Count running flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 349.9 |
| 11 | Count crashed flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 346.9 |
| 12 | Read latest artifacts | POST | `/artifacts/latest/filter` | 200 | 200 | PASS | 377.2 |
| 13 | Create ad-hoc flow run from deployment | POST | `/deployments/3516c8b9-70d8-4495-aa77-ca0b50ee1a4c/create_flow_run` | 201 | 201 | PASS | 440.3 |
| 14 | Unknown flow id returns 404 | GET | `/flows/00000000-0000-0000-0000-000000000000` | 404 | 404 | PASS | 332.4 |
| 15 | Unknown deployment id returns 404 | GET | `/deployments/00000000-0000-0000-0000-000000000000` | 404 | 404 | PASS | 351.5 |
| 16 | Invalid body returns 422 | POST | `/flow_runs/filter` | 422 | 422 | PASS | 319.4 |
| 17 | Invalid API key is rejected (401) | POST | `/flows/filter` | 401/403 | 401 | PASS | 313.9 |

## Sample requests and responses

### Read flows (filter by name)
`POST {{PREFECT_API_URL}}/flows/filter` -> **200**

Request body:
```json
{
  "flows": {
    "name": {
      "any_": [
        "telco-churn-dataops-pipeline"
      ]
    }
  },
  "limit": 5
}
```
Response (first records, truncated):
```json
[
  {
    "id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
    "created": "2026-12-06T18:35:26.425940Z",
    "updated": "2026-12-06T18:35:26.425943Z",
    "name": "telco-churn-dataops-pipeline",
    "tags": [],
    "labels": {},
    "created_by": {
      "id": "9ff42ea5-8330-4ad1-87dd-9ac6e3ea201e",
      "type": "USER",
      "display_value": "gamma5-glashow-terminus"
    },
    "updated_by": null,
    "archived": false,
    "archived_at": null
  }
]
```

### Read flow by id
`GET {{PREFECT_API_URL}}/flows/8fd48415-1921-42c5-847b-3f2ce63be81a` -> **200**

Request body:
```json
null
```
Response (first records, truncated):
```json
{
  "id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
  "created": "2026-12-06T18:35:26.425940Z",
  "updated": "2026-12-06T18:35:26.425943Z",
  "name": "telco-churn-dataops-pipeline",
  "tags": [],
  "labels": {},
  "created_by": {
    "id": "9ff42ea5-8330-4ad1-87dd-9ac6e3ea201e",
    "type": "USER",
    "display_value": "gamma5-glashow-terminus"
  },
  "updated_by": null,
  "archived": false,
  "archived_at": null
}
```

### Read deployments of the flow
`POST {{PREFECT_API_URL}}/deployments/filter` -> **200**

Request body:
```json
{
  "flows": {
    "id": {
      "any_": [
        "8fd48415-1921-42c5-847b-3f2ce63be81a"
      ]
    }
  },
  "limit": 10
}
```
Response (first records, truncated):
```json
[
  {
    "id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
    "created": "2026-12-06T18:36:11.061217Z",
    "updated": "2026-12-08T01:27:52.418248Z",
    "infra_overrides": {},
    "name": "telco-churn-every-2-min",
    "version_id": "06b175d1-4a5d-7081-8000-9a06feb28029",
    "version": "1.0.0",
    "version_info": {
      "type": "prefect:simple",
      "version": "1.0.0"
    },
    "branch": null,
    "root": null,
    "base": null,
    "description": "Runs pre-processing + EDA on the Telco churn dataset every 2 minutes.",
    "flow_id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
    "schedule": {
      "cron": "*/2 * * * *",
      "timezone": null,
      "day_or": true
    },
    "is_schedule_active": true,
    "paused": false,
    "disabled": false,
    "pending_claim": null,
    "schedules": [
      {
        "id": "acc80c2b-bd39-47bf-9667-9aef41d399cd",
        "created": "2026-12-08T01:27:48.589400Z",
        "updated": "2026-12-08T01:27:49.022804Z",
        "deployment_id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
        "schedule": {
          "cron": "*/2 * * * *",
          "timezone": null,
          "day_or": true
        },
        "active": true,
        "last_scheduled_at": "2026-12-08T01:27:49.254926Z",
        "soonest_scheduled_run": "2026-12-08T01:28:00Z",
        "latest_scheduled_run": "2026-12-08T03:28:00Z",
        "max_active_runs": null,
        "max_scheduled_runs": null,
        "catchup": false,
        "parameters": {},
        "slug": null
      }
 
```

### Read deployment by name
`GET {{PREFECT_API_URL}}/deployments/name/telco-churn-dataops-pipeline/telco-churn-every-2-min` -> **200**

Request body:
```json
null
```
Response (first records, truncated):
```json
{
  "id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
  "created": "2026-12-06T18:36:11.061217Z",
  "updated": "2026-12-08T01:27:52.418248Z",
  "infra_overrides": {},
  "name": "telco-churn-every-2-min",
  "version_id": "06b175d1-4a5d-7081-8000-9a06feb28029",
  "version": "1.0.0",
  "version_info": {
    "type": "prefect:simple",
    "version": "1.0.0"
  },
  "branch": null,
  "root": null,
  "base": null,
  "description": "Runs pre-processing + EDA on the Telco churn dataset every 2 minutes.",
  "flow_id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
  "schedule": {
    "cron": "*/2 * * * *",
    "timezone": null,
    "day_or": true
  },
  "is_schedule_active": true,
  "paused": false,
  "disabled": false,
  "pending_claim": null,
  "schedules": [
    {
      "id": "acc80c2b-bd39-47bf-9667-9aef41d399cd",
      "created": "2026-12-08T01:27:48.589400Z",
      "updated": "2026-12-08T01:27:49.022804Z",
      "deployment_id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
      "schedule": {
        "cron": "*/2 * * * *",
        "timezone": null,
        "day_or": true
      },
      "active": true,
      "last_scheduled_at": "2026-12-08T01:27:49.254926Z",
      "soonest_scheduled_run": "2026-12-08T01:28:00Z",
      "latest_scheduled_run": "2026-12-08T03:28:00Z",
      "max_active_runs": null,
      "max_scheduled_runs": null,
      "catchup": false,
      "parameters": {},
      "slug": null
    }
  ],
  "concurrency_limit": null,
  "global_concurrency_limit": null,
  "concurrency_options": nu
```

### Read recent flow runs
`POST {{PREFECT_API_URL}}/flow_runs/filter` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "expected_start_time": {
      "before_": "2026-12-08T01:28:49.666375Z"
    }
  },
  "sort": "EXPECTED_START_TIME_DESC",
  "limit": 15
}
```
Response (first records, truncated):
```json
[
  {
    "id": "06b175d1-50d4-7f6d-8000-39983149a64f",
    "created": "2026-12-08T01:27:49.116962Z",
    "updated": "2026-12-08T01:28:17.072685Z",
    "name": "mellow-tiger",
    "flow_id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
    "flow_name": "telco-churn-dataops-pipeline",
    "flow_version": null,
    "state_id": "06b175d3-10bc-7b7d-8000-77c6895d397f",
    "deployment_id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
    "deployment_version_id": "06b175d1-4a5d-7081-8000-9a06feb28029",
    "deployment_version_info": {
      "type": "prefect:simple",
      "version": "1.0.0"
    },
    "deployment_version": "1.0.0",
    "work_queue_id": null,
    "work_queue_name": null,
    "parameters": {},
    "idempotency_key": "scheduled 3516c8b9-70d8-4495-aa77-ca0b50ee1a4c acc80c2b-bd39-47bf-9667-9aef41d399cd 2026-12-08 01:28:00+00:00",
    "context": {},
    "empirical_policy": {
      "max_retries": 0,
      "retry_delay_seconds": 0.0,
      "retries": null,
      "retry_delay": null,
      "pause_keys": [],
      "resuming": false,
      "retry_type": null
    },
    "tags": [
      "auto-scheduled",
      "assignment-1",
      "dataops",
      "telco-churn"
    ],
    "labels": {
      "prefect.flow.id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
      "prefect.deployment.id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
    },
    "parent_task_run_id": null,
    "state_type": "SCHEDULED",
    "state_name": "Late",
    "run_count": 0,
    "expected_start_time": "2026-12-08T01:28:00Z",
    "n
```

### Read upcoming scheduled runs
`POST {{PREFECT_API_URL}}/flow_runs/filter` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "expected_start_time": {
      "after_": "2026-12-08T01:28:49.666375Z"
    }
  },
  "sort": "EXPECTED_START_TIME_ASC",
  "limit": 5
}
```
Response (first records, truncated):
```json
[
  {
    "id": "06b175d1-50d5-7c4d-8000-5c179a41261b",
    "created": "2026-12-08T01:27:49.116982Z",
    "updated": "2026-12-08T01:27:49.116983Z",
    "name": "natural-sheep",
    "flow_id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
    "flow_name": "telco-churn-dataops-pipeline",
    "flow_version": null,
    "state_id": "06b175d1-50d5-7cd6-8000-c9549c620517",
    "deployment_id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
    "deployment_version_id": "06b175d1-4a5d-7081-8000-9a06feb28029",
    "deployment_version_info": {
      "type": "prefect:simple",
      "version": "1.0.0"
    },
    "deployment_version": "1.0.0",
    "work_queue_id": null,
    "work_queue_name": null,
    "parameters": {},
    "idempotency_key": "scheduled 3516c8b9-70d8-4495-aa77-ca0b50ee1a4c acc80c2b-bd39-47bf-9667-9aef41d399cd 2026-12-08 01:30:00+00:00",
    "context": {},
    "empirical_policy": {
      "max_retries": 0,
      "retry_delay_seconds": 0.0,
      "retries": null,
      "retry_delay": null,
      "pause_keys": [],
      "resuming": false,
      "retry_type": null
    },
    "tags": [
      "auto-scheduled",
      "assignment-1",
      "dataops",
      "telco-churn"
    ],
    "labels": {
      "prefect.flow.id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
      "prefect.deployment.id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
    },
    "parent_task_run_id": null,
    "state_type": "SCHEDULED",
    "state_name": "Scheduled",
    "run_count": 0,
    "expected_start_time": "2026-12-08T01:30:00Z",

```

### Count completed flow runs
`POST {{PREFECT_API_URL}}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "state": {
      "type": {
        "any_": [
          "COMPLETED"
        ]
      }
    }
  }
}
```
Response (first records, truncated):
```json
48
```

### Count failed flow runs
`POST {{PREFECT_API_URL}}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "state": {
      "type": {
        "any_": [
          "FAILED"
        ]
      }
    }
  }
}
```
Response (first records, truncated):
```json
0
```

### Count scheduled flow runs
`POST {{PREFECT_API_URL}}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "state": {
      "type": {
        "any_": [
          "SCHEDULED"
        ]
      }
    }
  }
}
```
Response (first records, truncated):
```json
752
```

### Count running flow runs
`POST {{PREFECT_API_URL}}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "state": {
      "type": {
        "any_": [
          "RUNNING"
        ]
      }
    }
  }
}
```
Response (first records, truncated):
```json
2
```

### Count crashed flow runs
`POST {{PREFECT_API_URL}}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "deployment_id": {
      "any_": [
        "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c"
      ]
    },
    "state": {
      "type": {
        "any_": [
          "CRASHED"
        ]
      }
    }
  }
}
```
Response (first records, truncated):
```json
1
```

### Read latest artifacts
`POST {{PREFECT_API_URL}}/artifacts/latest/filter` -> **200**

Request body:
```json
{
  "artifacts": {
    "key": {
      "any_": [
        "telco-pipeline-run-report",
        "telco-summary-statistics",
        "telco-missing-values",
        "telco-data-types",
        "telco-normalization",
        "telco-cramers-v",
        "telco-feature-importance"
      ]
    }
  },
  "limit": 20
}
```
Response (first records, truncated):
```json
[
  {
    "id": "b7a5887b-2ff7-4798-97a4-d7800a5a2f81",
    "created": "2026-12-06T18:35:34.826122Z",
    "updated": "2026-12-08T01:28:52.117985Z",
    "key": "telco-pipeline-run-report",
    "latest_id": "6b2ff075-07a6-4593-825c-45e5e0589178",
    "type": "markdown",
    "description": "Per-run DataOps summary",
    "data": "# Telco churn pipeline run - telco-run-20261208-012844\n*Finished 2026-12-08 01:28:52 UTC in 5.7 s*\n\n| Metric | Value |\n|---|---|\n| Rows ingested | 7,043 |\n| Columns | 21 |\n| Missing cells found | 11 |\n| Values imputed | 11 |\n| Churn rate | 26.54% |\n| Encoded feature count | 38 |\n| Validation ROC-AUC | 0.8418 |\n\n## Top features (Random Forest)\n| Rank | Feature | Importance |\n|---|---|---|\n| 1 | Contract | 0.1752 |\n| 2 | tenure_zscore | 0.1472 |\n| 3 | TotalCharges_zscore | 0.1016 |\n| 4 | OnlineSecurity_No | 0.0842 |\n| 5 | MonthlyCharges_zscore | 0.0632 |\n| 6 | TechSupport_No | 0.0595 |\n| 7 | InternetService_Fiber optic | 0.0524 |\n| 8 | PaymentMethod_Electronic check | 0.0413 |\n| 9 | InternetService_DSL | 0.0246 |\n| 10 | OnlineBackup_No | 0.0212 |\n\n## Strongest categorical associations with churn (Cramer's V)\n| Feature | Cramer's V |\n|---|---|\n| Contract | 0.410 |\n| OnlineSecurity | 0.347 |\n| TechSupport | 0.343 |\n| InternetService | 0.322 |\n| PaymentMethod | 0.303 |\n\n## Churn rate by tenure group\n| Tenure (months) | Customers | Churn rate |\n|---|---|---|\n| 0-12 | 2,186 | 47.4% |\n| 13-24 | 1,024 | 28.7% |\n| 25-36 | 8
```

### Create ad-hoc flow run from deployment
`POST {{PREFECT_API_URL}}/deployments/3516c8b9-70d8-4495-aa77-ca0b50ee1a4c/create_flow_run` -> **201**

Request body:
```json
{
  "name": "api-triggered-012852",
  "tags": [
    "triggered-via-api"
  ]
}
```
Response (first records, truncated):
```json
{
  "id": "06b175d5-501e-73aa-8000-d85299872a7e",
  "created": "2026-12-08T01:28:53.006422Z",
  "updated": "2026-12-08T01:28:52.995755Z",
  "name": "api-triggered-012852",
  "flow_id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
  "flow_name": "telco-churn-dataops-pipeline",
  "flow_version": null,
  "state_id": "06b175d5-5006-71c1-8000-4b3996265b59",
  "deployment_id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
  "deployment_version_id": "06b175d1-4a5d-7081-8000-9a06feb28029",
  "deployment_version_info": {
    "type": "prefect:simple",
    "version": "1.0.0"
  },
  "deployment_version": "1.0.0",
  "work_queue_id": null,
  "work_queue_name": null,
  "parameters": {},
  "idempotency_key": null,
  "context": {},
  "empirical_policy": {
    "max_retries": 0,
    "retry_delay_seconds": 0.0,
    "retries": null,
    "retry_delay": null,
    "pause_keys": [],
    "resuming": false,
    "retry_type": null
  },
  "tags": [
    "telco-churn",
    "assignment-1",
    "triggered-via-api",
    "dataops"
  ],
  "labels": {
    "prefect.flow.id": "8fd48415-1921-42c5-847b-3f2ce63be81a",
    "prefect.flow.name": "telco-churn-dataops-pipeline",
    "prefect.deployment.id": "3516c8b9-70d8-4495-aa77-ca0b50ee1a4c",
    "prefect.deployment.name": "telco-churn-every-2-min",
    "prefect.deployment.version": "1.0.0",
    "prefect.deployment.version-id": "06b175d1-4a5d-7081-8000-9a06feb28029",
    "prefect.deployment.version-type": "prefect:simple"
  },
  "parent_task_run_id": null,
  "state_type": "SCHED
```

### Unknown flow id returns 404
`GET {{PREFECT_API_URL}}/flows/00000000-0000-0000-0000-000000000000` -> **404**

Request body:
```json
null
```
Response (first records, truncated):
```json
{
  "detail": "Flow not found"
}
```

### Unknown deployment id returns 404
`GET {{PREFECT_API_URL}}/deployments/00000000-0000-0000-0000-000000000000` -> **404**

Request body:
```json
null
```
Response (first records, truncated):
```json
{
  "detail": "Deployment not found"
}
```

### Invalid body returns 422
`POST {{PREFECT_API_URL}}/flow_runs/filter` -> **422**

Request body:
```json
{
  "limit": "not-a-number"
}
```
Response (first records, truncated):
```json
{
  "exception_message": "Invalid request received.",
  "exception_detail": [
    {
      "type": "int_parsing",
      "loc": [
        "body",
        "limit"
      ],
      "msg": "Input should be a valid integer, unable to parse string as an integer",
      "input": "not-a-number"
    }
  ],
  "request_body": {
    "limit": "not-a-number"
  }
}
```

### Invalid API key is rejected (401)
`POST {{PREFECT_API_URL}}/flows/filter` -> **401**

Request body:
```json
{
  "limit": 1
}
```
Response (first records, truncated):
```json
{
  "detail": "Invalid authentication credentials"
}
```
