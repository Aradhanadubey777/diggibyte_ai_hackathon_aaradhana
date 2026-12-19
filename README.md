# Historical Data Migration Factory — Banking Lakehouse Platform

An end-to-end, metadata-driven data migration, reconciliation, risk scoring, and operational governance platform built on **Databricks Lakehouse** (Unity Catalog, Lakeflow Spark Declarative Pipelines, Lakeflow Jobs, MLflow, Databricks SQL AI Functions, AI/BI Dashboards, and Databricks Apps).

---

## 1. Executive Summary

Banking enterprises migrating legacy records from core banking ERPs, partner payment gateways, and regulatory file exchanges require provable data integrity, zero silent data loss, and auditable exception handling.

This platform implements a repeatable **Bronze → Silver (+ Quarantine) → Gold** migration factory that:
- Ingests multi-format legacy feeds (**CSV**, **JSON/NDJSON**, **Parquet**) incrementally via **Lakeflow Auto Loader** with automatic schema-drift capture (`_rescued_data`).
- Enforces **6 data quality dimensions** (schema, completeness, domain validity, uniqueness, freshness, and source-to-target reconciliation) while isolating invalid rows into governed **Quarantine tables** with explicit failure reasons.
- Guarantees **zero silent data loss** and **idempotent retries** (`Bronze Raw == Silver Valid + Quarantined + Deduplicated`).
- Scores transaction-level behavioral anomalies and batch-level operational risk using an explainable **Isolation Forest** model validated against ground truth in **MLflow**.
- Generates **evidence-grounded incident briefs** using `ai_query('system.ai.claude-haiku-5-5', ...)` strictly anchored in Gold reconciliation and DQ metrics.
- Exposes live operational visibility through a **Databricks AI/BI Dashboard**, **Power BI DirectQuery semantic views**, and a **FastAPI Governance Web Application** (`MigrationOps`) featuring end-to-end record lineage tracing and human-in-the-loop safe remediation approvals.

![Banking Historical Data Migration Factory — Diggibyte & Databricks Lakehouse Architecture](docs/architecture_diagram.jpg)

---

## 2. Live Environment & Deployed Assets

- **Databricks Workspace**: `https://diggibyte.databricks.com/?o=7474644116043573`
- **Unity Catalog**: `aradhana_dubey` (`landing`, `bronze`, `silver`, `gold`)
- **SQL Warehouse**: `aradhana_dubey` (`200d41059a57b7c0`, Serverless 2X-Small)

| Component | Deployed Resource |
|---|---|
| **Operational Governance App (`MigrationOps`)** | https://bank-mig-aradhana-dubey-7474644116043573.aws.databricksapps.com |
| **AI/BI Operations Dashboard (Published)** | https://diggibyte.databricks.com/sql/dashboardsv3/01f1fb6e5dea1c4bbf0093526e5f257d/published |
| **Lakeflow Spark Declarative Pipeline (SDP)** | https://diggibyte.databricks.com/#joblist/pipelines/bf0bb045-667e-4fa0-81f3-f84af5bb3943 |
| **Serverless Lakeflow Orchestration Job** | https://diggibyte.databricks.com/jobs/652061649241460 |
| **MLflow Evaluation Experiment** | `/Users/aradhana.dubey@diggibyte.com/de028_banking_migration_anomaly_eval` |

---

## 3. Repository Structure (Databricks Asset Bundle)

```text
banking_migration_factory/
├── databricks.yml                                      # DABs root manifest (dev & prod targets)
├── README.md                                           # Platform documentation & runbook
├── config/
│   └── migration_sources.json                          # Metadata-driven source, DQ & risk configuration
├── docs/
│   ├── architecture.md                                 # Technical architecture & data model
│   ├── architecture_diagram.jpg                        # Diggibyte + Databricks Lakehouse architecture
│   └── Banking_Migration_Factory_Presentation.pptx     # Client presentation deck
├── resources/
│   ├── migration_sdp.pipeline.yml                      # Lakeflow SDP pipeline (Serverless)
│   ├── migration_factory.job.yml                       # 3-task Serverless Lakeflow Job
│   ├── migration_ops.dashboard.yml                     # Databricks AI/BI Dashboard
│   └── migration_ops.app.yml                           # Databricks App (On-Behalf-Of SQL scope)
├── sample_data/
│   ├── baseline/                                       # Clean baseline batch (CSV, JSON, Parquet)
│   └── fault_injection/                                # Controlled fault batch + ground-truth labels
└── src/
    ├── data_gen/
    │   └── generate_banking_data.py                    # Deterministic synthetic data & fault generator
    ├── pipelines/
    │   └── banking_migration_sdp.py                    # Medallion SDP pipeline (Bronze/Silver/Gold)
    ├── ml/
    │   └── anomaly_and_risk_scoring.py                 # Isolation Forest + Batch Risk Index + MLflow
    ├── genai/
    │   └── generate_incident_briefs.py                 # Grounded ai_query() briefs + BI views + audit table
    ├── dashboards/
    │   └── migration_ops.lvdash.json                   # 2-page Lakeview AI/BI Dashboard definition
    └── app/
        ├── app.py                                      # FastAPI REST backend (On-Behalf-Of SQL auth)
        ├── static/index.html                           # Single-Page Governance Console UI
        ├── app.yaml                                    # Databricks App runtime config (uvicorn)
        └── requirements.txt                            # Python dependencies
```

---

## 4. Medallion Data Model (`aradhana_dubey`)

| Layer | Schema | Tables / Views | Purpose |
|---|---|---|---|
| **Landing** | `landing` | Volumes: `source_files`, `config` | Multi-format raw drops (CSV, JSON, Parquet) and `migration_sources.json` |
| **Bronze** | `bronze` | `bronze_accounts_raw`, `bronze_transactions_raw`, `bronze_fx_ref_raw` | Immutable raw streaming tables preserving `_rescued_data`, `_source_file`, `_ingest_ts`, `_row_hash` |
| **Silver** | `silver` | `silver_accounts`, `silver_transactions`, `silver_fx_ref`, `silver_accounts_quarantine`, `silver_transactions_quarantine` | Deduplicated, USD-normalized valid records + explicit Quarantine tables with `dq_failure_reasons` |
| **Gold** | `gold` | `gold_customer_account_360`, `gold_daily_ledger_summary`, `gold_reconciliation_report`, `gold_dq_summary`, `gold_record_lineage`, `gold_anomaly_scores`, `gold_batch_risk_scores`, `gold_model_evaluation`, `gold_ai_incident_briefs`, `gold_remediation_approvals` | Curated banking ledger, source-to-target reconciliation, record lineage, ML risk scores, grounded AI briefs, and immutable approval audit log |
| **BI Semantic** | `gold` | `vw_pbi_migration_kpis`, `vw_pbi_reconciliation`, `vw_pbi_dq_exceptions`, `vw_pbi_anomaly_risk` | DirectQuery semantic views for Databricks AI/BI Dashboard and Power BI |

---

## 5. Validation Results (Baseline vs. Controlled Fault Injection)

### Source-to-Target Reconciliation (`aradhana_dubey.gold.vw_pbi_reconciliation`)

| Metric | Batch 1 (`BATCH_20261219_001` — Baseline) | Batch 2 (`BATCH_20261219_002_FAULT` — Fault Injection) |
|---|---|---|
| **Bronze Raw Records** | `5,000` | `600` |
| **Silver Valid Published** | `5,000` (`100.0%`) | `490` (`81.67%`) |
| **Quarantined Defects** | `0` | `70` |
| **Duplicate Replays Deduplicated** | `0` | `40` |
| **Late Arrivals Flagged (>2d SLA)** | `0` | `30` |
| **Schema Drift Captured (`_rescued_data`)** | `0` | `25` |
| **Silent Data Loss** | **`0`** | **`0`** (`490 + 70 + 40 = 600`) |
| **Monetary Variance (USD)** | `$0.00` (`RECONCILED`) | `$38,218.28` (`VARIANCE_DETECTED`) |
| **Operational Risk Score / Tier** | `0.55` (`LOW`) | `51.17` (`HIGH`) |
| **AI Root Cause Classification** | `HEALTHY` | `MULTI_FACTOR_SOURCE_INCIDENT` |

### ML Anomaly Detection Validation (`aradhana_dubey.gold.gold_model_evaluation`)

| Evaluation Scope | Evaluated Records | Precision | Recall | F1-Score |
|---|---:|---:|---:|---:|
| **End-to-End Platform (SDP DQ + Isolation Forest)** | `560` | **94.03%** | **90.00%** | **0.9197** |
| **Silver Behavioral ML Only (Isolation Forest)** | `490` | **87.50%** | **80.00%** | **0.8358** |

---

## 6. Deployment & Reproduction Runbook

### Prerequisites
- Databricks CLI `>= v1.27.0` configured with profile `aradhana_dubey`
- Python 3.10+ with `pandas` and `pyarrow` (for regenerating synthetic datasets locally)

### Step-by-Step Execution
```powershell
# 1. Generate and upload Batch 1 (Clean Baseline)
python src/data_gen/generate_banking_data.py --mode baseline --output-root sample_data/baseline
databricks fs cp -r sample_data/baseline/accounts dbfs:/Volumes/aradhana_dubey/landing/source_files/accounts --overwrite --profile aradhana_dubey
databricks fs cp -r sample_data/baseline/transactions dbfs:/Volumes/aradhana_dubey/landing/source_files/transactions --overwrite --profile aradhana_dubey
databricks fs cp -r sample_data/baseline/fx_ref dbfs:/Volumes/aradhana_dubey/landing/source_files/fx_ref --overwrite --profile aradhana_dubey

# 2. Validate and deploy the Databricks Asset Bundle
databricks bundle validate --strict --target dev --profile aradhana_dubey
databricks bundle deploy --target dev --profile aradhana_dubey

# 3. Execute the End-to-End Lakeflow Job (SDP -> ML -> GenAI & Views)
databricks bundle run banking_migration_factory_job --target dev --profile aradhana_dubey

# 4. Inject Batch 2 (Controlled Faults) and re-run the Lakeflow Job
python src/data_gen/generate_banking_data.py --mode fault_injection --output-root sample_data/fault_injection
databricks fs cp -r sample_data/fault_injection/accounts dbfs:/Volumes/aradhana_dubey/landing/source_files/accounts --overwrite --profile aradhana_dubey
databricks fs cp -r sample_data/fault_injection/transactions dbfs:/Volumes/aradhana_dubey/landing/source_files/transactions --overwrite --profile aradhana_dubey
databricks fs cp -r sample_data/fault_injection/ground_truth dbfs:/Volumes/aradhana_dubey/landing/source_files/ground_truth --overwrite --profile aradhana_dubey
databricks bundle run banking_migration_factory_job --target dev --profile aradhana_dubey

# 5. Start the Operational Governance App
databricks bundle run banking_migration_app --target dev --profile aradhana_dubey
```

---

## 7. Power BI DirectQuery Connection Guide

1. Open **Power BI Desktop** → **Get Data** → **Databricks**.
2. Configure connection:
   - **Server Hostname**: `diggibyte.databricks.com`
   - **HTTP Path**: `/sql/1.0/warehouses/200d41059a57b7c0?o=7474644116043573`
   - **Data Connectivity Mode**: `DirectQuery`
3. Authenticate with Azure AD / OAuth.
4. Select catalog **`aradhana_dubey`** → schema **`gold`** and load `vw_pbi_migration_kpis`, `vw_pbi_reconciliation`, `vw_pbi_dq_exceptions`, and `vw_pbi_anomaly_risk`.

---

## 8. Production Cost Estimate & FinOps Controls

Estimated monthly production run cost for a mid-size banking workload (~500K–1M transactions/day, incremental runs, 20–30 BI/ops users, ~100–500 GB Delta storage):

| Component | Production Usage Pattern | Estimated Monthly Cost (USD) |
|---|---|---:|
| **Lakeflow SDP Pipeline (Serverless, Triggered)** | Incremental runs (~15–20 min/day) | \$30 – \$80 |
| **Lakeflow Serverless Jobs (ML + GenAI)** | Daily scoring & evaluation (~10 min/day) | \$15 – \$35 |
| **Serverless SQL Warehouse (2X-Small, 5-min Auto-Stop)** | ~2–3 active query hrs/day (AI/BI, Power BI, App) | \$170 – \$250 |
| **Databricks App (`MigrationOps` FastAPI, Medium)** | Business hours (~10 hrs/day) | \$40 – \$75 |
| **GenAI Triage (`claude-haiku-5-5` via `ai_query`)** | Batch-level summaries (~30–100 batches/mo) | \$1 – \$5 |
| **Cloud Storage (S3 / ADLS Delta + UC Volumes)** | 100–500 GB Bronze/Silver/Gold + audit logs | \$5 – \$20 |
| **Estimated Total** | **Full Governed Migration Factory** | **~\$260 – \$465 / month** |

**Built-in FinOps Guardrails:**
- **Triggered Serverless Compute**: Zero idle cluster burn; compute scales up on arrival and stops immediately.
- **Batch-Granularity AI**: `ai_query()` summarizes aggregated Gold JSON per batch rather than per row (keeping GenAI spend under \$5/month).
- **Auto-Stop SQL Warehouse**: Scales to \$0 after 5 minutes of inactivity while serving AI/BI, Power BI, and MigrationOps.

---

## 9. Assumptions, Governance Controls & Production Roadmap

- **Synthetic Data Only**: All datasets are deterministically generated (`seed=42`) with zero real customer PII.
- **Safe-by-Default Governance**: The operational console never executes automated `DELETE` or unapproved mutations against Bronze/Silver/Gold; all operator decisions are logged immutably to `aradhana_dubey.gold.gold_remediation_approvals` in safe test mode.
- **Enterprise Ingestion Extension**: File-based Auto Loader feeds can be paired directly with **Lakeflow Connect** managed JDBC/SaaS connectors (SQL Server, PostgreSQL, Salesforce) feeding the same Bronze contract.
- **Next Production Milestones**: Enable Unity Catalog row filters and column masks for regulated PII fields, attach Lakeflow SQL Alerts for `HIGH`/`CRITICAL` batches, and wire Git-based CI/CD across `dev` and `prod` bundle targets.
