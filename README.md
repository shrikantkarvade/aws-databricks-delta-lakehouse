# 🏗️ aws-databricks-delta-lakehouse

Governed, event-driven Delta Lakehouse on **AWS** and **Databricks** built with **Unity Catalog**, **Apache Spark / PySpark**, **Terraform**, and **GitHub Actions CI/CD**. Designed as a public, commit-by-commit reference architecture for technical deep dives and hands-on experimentation.

---

## 🏛️ Architecture Overview

* 🪣 **Storage & Governance:** Amazon S3 storage paired with Databricks Unity Catalog (`catalog`, `schema`, `table`, and `databricks_grants`) for table-level `SELECT` and `MODIFY` privileges.
* 🔁 **Event Deduplication & Upserts:** Window-based deduplication (`deduplicate_events`) normalizing statuses and deriving `event_date` and `processed_at`, followed by idempotent `DeltaTable.merge` upserts (`uc_merge_delta.py`).
* 🗓️ **Cross-Partition Reconciliation:** Lookback window reconciliation (`weekly_reconcile_delta.py`) that detects late-arriving events whose `event_timestamp` advances across `event_date` partitions, deletes stale old-partition rows safely, and merges updated records.
* ⚙️ **Resilient Job Orchestration:** Terraform-managed Databricks Jobs with Quartz cron schedules, concurrency limits and queueing, task-level retries and timeouts, and email/webhook failure notifications.
* 🧪 **Testing & CI/CD:** Local `pytest` unit and integration suite backed by `pyspark` and `delta-spark` in isolated temporary directories, gating Terraform `plan` and `apply` in GitHub Actions with AWS OIDC authentication.

---

## 📁 Repository Structure

```text
.
├── .github/
│   └── workflows/
│       └── lakehouse-ci-cd.yml            # PySpark/Delta pytest gate + concurrency + OIDC Terraform plan/apply
├── infra/
│   ├── providers.tf                       # AWS & Databricks provider config + OIDC role setup
│   ├── s3_dynamodb.tf                     # Raw/Delta S3 buckets + Terraform remote state & locking
│   ├── unity_catalog.tf                   # Catalog, schemas, external locations, databricks_table
│   ├── unity_catalog_grants.tf            # SELECT/MODIFY grants via databricks_grants
│   ├── databricks_jobs.tf                 # Daily merge & weekly reconciliation databricks_job defs
│   ├── databricks_schedules.tf            # Quartz cron schedules & pause_status for daily/weekly jobs
│   ├── databricks_concurrency.tf          # max_concurrent_runs and queue settings on jobs
│   ├── databricks_notifications.tf        # Email & webhook notification destinations on failure
│   ├── databricks_task_policies.tf        # Task-level max_retries, min_retry_interval_millis, timeout_seconds
│   ├── variables.tf
│   └── outputs.tf
├── src/
│   ├── __init__.py
│   ├── utils/
│   │   ├── __init__.py
│   │   └── uc_config.py                   # resolve_target_table() with argparse + env var fallback
│   ├── transforms/
│   │   ├── __init__.py
│   │   └── dedup.py                       # deduplicate_events() window row_number + normalization
│   └── jobs/
│       ├── __init__.py
│       ├── uc_merge_delta.py              # Daily batch dedup + Unity Catalog Delta MERGE job
│       └── weekly_reconcile_delta.py      # Cross-partition date shift cleanup + lookback MERGE job
├── tests/
│   ├── __init__.py
│   ├── conftest.py                        # Local PySpark + delta-spark session fixture
│   ├── test_deduplication.py              # Batch window deduplication & null-handling tests
│   └── test_dedup_merge_reconciliation.py  # Chained dedup + partition shift delete + MERGE test
├── .gitignore
├── LICENSE
└── README.md