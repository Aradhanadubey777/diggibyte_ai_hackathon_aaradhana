# Technical Architecture — Banking Historical Data Migration Factory

## 1. End-to-End Architecture

![Banking Historical Data Migration Factory — Diggibyte & Databricks Lakehouse Architecture](architecture_diagram.jpg)

## 2. Data Quality & Reconciliation Contract

Every migration batch is verified against six automated controls:
1. **Schema Evolution**: Auto Loader `schemaEvolutionMode="rescue"` captures unexpected columns and unparseable types in `_rescued_data` without failing ingestion.
2. **Completeness**: Non-null primary keys (`transaction_id`, `account_id`), `amount`, and `currency`.
3. **Domain & Referential Validity**: Positive numeric amounts, approved currencies (`USD`, `EUR`, `GBP`, `INR`), valid transaction types, active/dormant account lookup (rejects orphan and `CLOSED` accounts).
4. **Uniqueness & Idempotency**: Deterministic window deduplication on `transaction_id` across batches.
5. **Freshness**: Flags late-arriving records exceeding the 2-day SLA (`is_late_arrival = true`) without silent drops.
6. **Mathematical Reconciliation**: Guarantees `bronze_raw_count == silver_valid_count + quarantine_count + duplicate_count` (`silent_data_loss_count = 0`) and computes exact USD variance between Bronze and Gold.

## 3. Explainable Risk Scoring & Grounded AI Triage

- **Transaction Anomaly Model**: `IsolationForest` trained on 5 standardized features (`amount_usd_zscore`, `late_arrival_days`, `is_off_hours`, `account_batch_velocity`, `balance_impact_ratio`), emitting a normalized `0–100` score and human-readable `top_risk_drivers`.
- **Batch Operational Risk Index (`0–100`)**: Transparent weighted formula combining DQ failure rate (30%), duplicate rate (20%), rescued schema rate (20%), reconciliation variance flag (15%), and ML anomaly rate (15%).
- **Grounded GenAI Triage**: `ai_query('system.ai.claude-haiku-5-5', ...)` summarizes structured JSON evidence from Gold tables, classifies root cause, and recommends safe human-approved remediation steps.
