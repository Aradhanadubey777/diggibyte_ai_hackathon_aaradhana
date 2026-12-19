# Databricks notebook source
"""
GenAI Incident Triage & Governance Views Bootstrap
DE-028: Historical Data Migration Factory - Banking Edition 28

1. Uses Databricks SQL ai_query('system.ai.claude-haiku-5-5', ...) grounded strictly
   in actual Gold reconciliation, DQ, and ML risk evidence to produce structured
   incident explanations and safe next actions -> aradhana_dubey.gold.gold_ai_incident_briefs
2. Ensures the immutable human-in-the-loop remediation audit table exists:
   -> aradhana_dubey.gold.gold_remediation_approvals
3. Creates Power BI DirectQuery semantic views in aradhana_dubey.gold.
"""

import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

CATALOG = "aradhana_dubey"
AI_MODEL = "system.ai.claude-haiku-5-5"

GOLD_BATCH_RISK = f"{CATALOG}.gold.gold_batch_risk_scores"
GOLD_DQ_SUMMARY = f"{CATALOG}.gold.gold_dq_summary"
GOLD_AI_BRIEFS = f"{CATALOG}.gold.gold_ai_incident_briefs"
GOLD_APPROVALS = f"{CATALOG}.gold.gold_remediation_approvals"


def ensure_approval_audit_table():
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {GOLD_APPROVALS} (
            approval_id STRING,
            batch_id STRING,
            transaction_id STRING,
            action_type STRING,
            execution_mode STRING,
            decision STRING,
            operator_email STRING,
            operator_comment STRING,
            evidence_snapshot STRING,
            decided_at TIMESTAMP
        )
        USING DELTA
        COMMENT 'Immutable human-in-the-loop remediation approval audit log (safe test mode / governed actions)'
    """)
    print(f"[Governance] Ensured audit table {GOLD_APPROVALS}")


def generate_ai_incident_briefs():
    batches = spark.read.table(GOLD_BATCH_RISK).toPandas()
    dq_df = spark.read.table(GOLD_DQ_SUMMARY).toPandas()

    briefs = []
    for _, row in batches.iterrows():
        batch_id = row["batch_id"]
        batch_dq = dq_df[dq_df["batch_id"] == batch_id]
        dq_breakdown = {
            r["dq_rule"]: int(r["failed_records"]) for _, r in batch_dq.iterrows()
        }

        evidence = {
            "batch_id": batch_id,
            "source_system": row["source_system"],
            "bronze_raw_count": int(row["bronze_raw_count"]),
            "silver_valid_count": int(row["silver_valid_count"]),
            "quarantine_count": int(row["quarantine_count"]),
            "duplicate_count": int(row["duplicate_count"]),
            "late_arrival_count": int(row["late_arrival_count"]),
            "rescued_schema_count": int(row["rescued_schema_count"]),
            "monetary_variance_usd": float(row["monetary_variance_usd"]),
            "recon_status": str(row["recon_status"]),
            "ml_anomaly_count": int(row["ml_anomaly_count"]),
            "high_value_anomalies": int(row["high_value_anomalies"]),
            "operational_risk_score": float(row["operational_risk_score"]),
            "risk_tier": str(row["risk_tier"]),
            "dq_rule_failures": dq_breakdown,
        }

        prompt = (
            "You are a Senior Banking Data Reliability Engineer triaging a historical data migration batch. "
            "Strictly base your analysis ONLY on the JSON evidence provided below. Do not invent numbers. "
            "Respond ONLY with a valid JSON object (no markdown fences) containing these exact keys: "
            "root_cause_category (one of: HEALTHY, SOURCE_DATA_DEFECT, SCHEMA_EVOLUTION, DUPLICATE_DELIVERY, MULTI_FACTOR_SOURCE_INCIDENT), "
            "severity (LOW, MEDIUM, HIGH, CRITICAL), "
            "executive_summary (2-3 concise sentences citing exact counts and USD variance), "
            "evidence_citations (short bulleted string of the top 3 concrete metrics), "
            "recommended_next_action (concrete safe remediation action requiring human approval; never suggest unapproved deletes). "
            f"Evidence JSON: {json.dumps(evidence)}"
        )

        # Call Databricks SQL ai_query() on the workspace Foundation Model
        escaped_prompt = prompt.replace("'", "''")
        ai_res = spark.sql(
            f"SELECT ai_query('{AI_MODEL}', '{escaped_prompt}') AS ai_response"
        ).collect()[0]["ai_response"]

        # Parse JSON safely with fallback
        cleaned = ai_res.strip()
        if cleaned.startswith("```"):
            cleaned = cleaned.strip("`").replace("json\n", "", 1).strip()
        try:
            parsed = json.loads(cleaned)
        except Exception:
            parsed = {
                "root_cause_category": "HEALTHY" if row["recon_status"] == "RECONCILED" else "MULTI_FACTOR_SOURCE_INCIDENT",
                "severity": str(row["risk_tier"]),
                "executive_summary": cleaned[:600],
                "evidence_citations": json.dumps(dq_breakdown),
                "recommended_next_action": "Review quarantine records in Operational App and approve safe remediation.",
            }

        briefs.append({
            "batch_id": batch_id,
            "model_used": AI_MODEL,
            "root_cause_category": str(parsed.get("root_cause_category", "UNKNOWN")),
            "severity": str(parsed.get("severity", row["risk_tier"])),
            "operational_risk_score": float(row["operational_risk_score"]),
            "monetary_variance_usd": float(row["monetary_variance_usd"]),
            "executive_summary": str(parsed.get("executive_summary", "")),
            "evidence_citations": str(parsed.get("evidence_citations", "")),
            "recommended_next_action": str(parsed.get("recommended_next_action", "")),
            "raw_evidence_json": json.dumps(evidence),
            "generated_at": datetime.now(timezone.utc),
        })

    import pandas as pd
    spark.createDataFrame(pd.DataFrame(briefs)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        GOLD_AI_BRIEFS
    )
    print(f"[GenAI] Generated {len(briefs)} evidence-grounded incident briefs in {GOLD_AI_BRIEFS}")


def create_powerbi_semantic_views():
    spark.sql(f"""
        CREATE OR REPLACE VIEW {CATALOG}.gold.vw_pbi_migration_kpis AS
        SELECT
            SUM(bronze_raw_count) AS total_bronze_records,
            SUM(silver_valid_count) AS total_silver_valid_records,
            SUM(quarantine_count) AS total_quarantined_records,
            SUM(duplicate_count) AS total_duplicate_records,
            SUM(late_arrival_count) AS total_late_arrivals,
            SUM(rescued_schema_count) AS total_rescued_schema_records,
            SUM(silent_data_loss_count) AS total_silent_data_loss,
            ROUND(SUM(silver_valid_count) * 1.0 / GREATEST(SUM(bronze_raw_count), 1), 4) AS overall_dq_pass_rate,
            ROUND(SUM(gold_published_amount_usd), 2) AS total_gold_published_usd,
            ROUND(SUM(monetary_variance_usd), 2) AS total_monetary_variance_usd
        FROM {CATALOG}.gold.gold_reconciliation_report
    """)

    spark.sql(f"""
        CREATE OR REPLACE VIEW {CATALOG}.gold.vw_pbi_reconciliation AS
        SELECT
            r.batch_id,
            r.source_system,
            r.bronze_raw_count,
            r.silver_valid_count,
            r.quarantine_count,
            r.duplicate_count,
            r.late_arrival_count,
            r.rescued_schema_count,
            r.silent_data_loss_count,
            r.dq_pass_rate_pct,
            r.bronze_total_amount_usd,
            r.gold_published_amount_usd,
            r.quarantined_amount_usd,
            r.monetary_variance_usd,
            r.recon_status,
            b.operational_risk_score,
            b.risk_tier,
            b.ml_anomaly_count
        FROM {CATALOG}.gold.gold_reconciliation_report r
        LEFT JOIN {CATALOG}.gold.gold_batch_risk_scores b
            ON r.batch_id = b.batch_id
    """)

    spark.sql(f"""
        CREATE OR REPLACE VIEW {CATALOG}.gold.vw_pbi_dq_exceptions AS
        SELECT
            batch_id,
            transaction_id,
            account_id,
            txn_type,
            currency,
            amount,
            amount_usd,
            concat_ws(', ', dq_failure_reasons) AS failure_reasons,
            has_rescued_data,
            _rescued_data,
            _source_file,
            _ingest_ts
        FROM {CATALOG}.silver.silver_transactions_quarantine
    """)

    spark.sql(f"""
        CREATE OR REPLACE VIEW {CATALOG}.gold.vw_pbi_anomaly_risk AS
        SELECT
            transaction_id,
            account_id,
            branch_code,
            batch_id,
            txn_type,
            currency,
            amount_usd,
            amount_usd_zscore,
            late_arrival_days,
            is_off_hours,
            account_batch_velocity,
            balance_impact_ratio,
            anomaly_score,
            is_ml_anomaly,
            risk_level,
            top_risk_drivers
        FROM {CATALOG}.gold.gold_anomaly_scores
    """)
    print(f"[BI] Created Power BI semantic views in {CATALOG}.gold")


if __name__ == "__main__":
    ensure_approval_audit_table()
    generate_ai_incident_briefs()
    create_powerbi_semantic_views()
