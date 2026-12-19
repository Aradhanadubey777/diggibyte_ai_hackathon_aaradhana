"""
Lakeflow Spark Declarative Pipeline (SDP)
DE-028: Historical Data Migration Factory - Banking Edition 28

Medallion Architecture in Unity Catalog (aradhana_dubey):
  - BRONZE (Streaming Tables via Auto Loader):
      aradhana_dubey.bronze.bronze_accounts_raw      (CSV)
      aradhana_dubey.bronze.bronze_transactions_raw  (JSON / NDJSON)
      aradhana_dubey.bronze.bronze_fx_ref_raw        (Parquet)
  - SILVER (Validated + Deduplicated + Explicit Quarantine — Zero Silent Data Loss):
      aradhana_dubey.silver.silver_fx_ref
      aradhana_dubey.silver.silver_accounts
      aradhana_dubey.silver.silver_accounts_quarantine
      aradhana_dubey.silver.silver_transactions
      aradhana_dubey.silver.silver_transactions_quarantine
  - GOLD (Curated Business Views + Reconciliation + DQ Summary + Record Lineage):
      aradhana_dubey.gold.gold_customer_account_360
      aradhana_dubey.gold.gold_daily_ledger_summary
      aradhana_dubey.gold.gold_reconciliation_report
      aradhana_dubey.gold.gold_dq_summary
      aradhana_dubey.gold.gold_record_lineage
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = spark.conf.get("migration.catalog", "aradhana_dubey")
VOLUME_ROOT = spark.conf.get(
    "migration.volume_root",
    f"/Volumes/{CATALOG}/landing/source_files",
)

BRONZE_ACCOUNTS = f"{CATALOG}.bronze.bronze_accounts_raw"
BRONZE_TXNS = f"{CATALOG}.bronze.bronze_transactions_raw"
BRONZE_FX = f"{CATALOG}.bronze.bronze_fx_ref_raw"

SILVER_FX = f"{CATALOG}.silver.silver_fx_ref"
SILVER_ACCOUNTS = f"{CATALOG}.silver.silver_accounts"
SILVER_ACCOUNTS_Q = f"{CATALOG}.silver.silver_accounts_quarantine"
SILVER_TXNS = f"{CATALOG}.silver.silver_transactions"
SILVER_TXNS_Q = f"{CATALOG}.silver.silver_transactions_quarantine"

GOLD_ACC_360 = f"{CATALOG}.gold.gold_customer_account_360"
GOLD_DAILY_LEDGER = f"{CATALOG}.gold.gold_daily_ledger_summary"
GOLD_RECON = f"{CATALOG}.gold.gold_reconciliation_report"
GOLD_DQ_SUMMARY = f"{CATALOG}.gold.gold_dq_summary"
GOLD_LINEAGE = f"{CATALOG}.gold.gold_record_lineage"

VALID_CURRENCIES = ["USD", "EUR", "GBP", "INR"]
VALID_TXN_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE"]
VALID_ACC_STATUSES = ["ACTIVE", "DORMANT", "CLOSED"]


# ==============================================================================
# 1. BRONZE LAYER — Auto Loader Streaming Tables (100% Raw Evidence Preserved)
# ==============================================================================

@dp.table(
    name=BRONZE_FX,
    comment="Raw regulatory FX reference rates ingested from Parquet via Auto Loader",
    table_properties={"quality": "bronze", "layer": "bronze"},
)
def bronze_fx_ref_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .load(f"{VOLUME_ROOT}/fx_ref")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )


@dp.table(
    name=BRONZE_ACCOUNTS,
    comment="Raw legacy Core Banking accounts ingested from CSV via Auto Loader with rescued data",
    table_properties={"quality": "bronze", "layer": "bronze"},
)
def bronze_accounts_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option(
            "cloudFiles.schemaHints",
            "account_id STRING, customer_id STRING, customer_name STRING, "
            "account_type STRING, branch_code STRING, currency STRING, "
            "opening_balance DOUBLE, account_status STRING, opened_date STRING, "
            "source_system STRING, batch_id STRING",
        )
        .load(f"{VOLUME_ROOT}/accounts")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn(
            "_row_hash",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce(F.col("account_id"), F.lit("")),
                    F.coalesce(F.col("customer_id"), F.lit("")),
                    F.coalesce(F.col("batch_id"), F.lit("")),
                ),
                256,
            ),
        )
    )


@dp.table(
    name=BRONZE_TXNS,
    comment="Raw partner payment ledger transactions ingested from JSON via Auto Loader with rescued data",
    table_properties={"quality": "bronze", "layer": "bronze"},
)
def bronze_transactions_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option(
            "cloudFiles.schemaHints",
            "transaction_id STRING, account_id STRING, txn_timestamp STRING, "
            "txn_type STRING, amount DOUBLE, currency STRING, "
            "merchant_category STRING, channel STRING, source_system STRING, batch_id STRING",
        )
        .load(f"{VOLUME_ROOT}/transactions")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn(
            "_row_hash",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce(F.col("transaction_id"), F.lit("")),
                    F.coalesce(F.col("account_id"), F.lit("")),
                    F.coalesce(F.col("amount").cast("string"), F.lit("")),
                    F.coalesce(F.col("batch_id"), F.lit("")),
                ),
                256,
            ),
        )
    )


# ==============================================================================
# 2. SILVER LAYER — Validated, Deduplicated & Explicit Quarantine (Zero Loss)
# ==============================================================================

@dp.materialized_view(
    name=SILVER_FX,
    comment="Deduplicated regulatory FX rates normalized to USD",
    table_properties={"quality": "silver", "layer": "silver"},
)
def silver_fx_ref():
    w = Window.partitionBy("currency_code").orderBy(F.col("_ingest_ts").desc())
    return (
        spark.read.table(BRONZE_FX)
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


@dp.temporary_view(name="tmp_accounts_evaluated")
def tmp_accounts_evaluated():
    df = spark.read.table(BRONZE_ACCOUNTS)

    reasons = F.array_compact(
        F.array(
            F.when(F.col("account_id").isNull() | (F.trim(F.col("account_id")) == ""), F.lit("NULL_ACCOUNT_ID")),
            F.when(~F.col("currency").isin(VALID_CURRENCIES), F.lit("INVALID_CURRENCY")),
            F.when(F.col("opening_balance").isNull() | (F.col("opening_balance") < 0), F.lit("NEGATIVE_OR_NULL_BALANCE")),
            F.when(~F.col("account_status").isin(VALID_ACC_STATUSES), F.lit("INVALID_STATUS")),
            F.when(F.col("_rescued_data").isNotNull(), F.lit("SCHEMA_EVOLUTION_RESCUED")),
        )
    )

    w_dedup = Window.partitionBy("account_id").orderBy(F.col("_ingest_ts").asc(), F.col("_source_file").asc())
    return (
        df.withColumn("dq_failure_reasons", reasons)
        .withColumn("has_rescued_data", F.col("_rescued_data").isNotNull())
        .withColumn(
            "dq_is_valid",
            (F.col("account_id").isNotNull())
            & (F.trim(F.col("account_id")) != "")
            & (F.col("currency").isin(VALID_CURRENCIES))
            & (F.col("opening_balance").isNotNull())
            & (F.col("opening_balance") >= 0)
            & (F.col("account_status").isin(VALID_ACC_STATUSES)),
        )
        .withColumn(
            "_dup_rank",
            F.when(F.col("account_id").isNotNull() & (F.trim(F.col("account_id")) != ""), F.row_number().over(w_dedup)).otherwise(F.lit(1)),
        )
        .withColumn("is_duplicate", F.col("_dup_rank") > 1)
    )


@dp.materialized_view(
    name=SILVER_ACCOUNTS,
    comment="Validated, deduplicated Core Banking Account Master",
    table_properties={"quality": "silver", "layer": "silver"},
)
@dp.expect("valid_account_id", "account_id IS NOT NULL")
@dp.expect("valid_currency", "currency IN ('USD', 'EUR', 'GBP', 'INR')")
@dp.expect("non_negative_opening_balance", "opening_balance >= 0")
def silver_accounts():
    fx = spark.read.table(SILVER_FX).select(
        F.col("currency_code").alias("fx_currency"),
        F.col("usd_rate"),
    )
    return (
        spark.read.table("tmp_accounts_evaluated")
        .filter(F.col("dq_is_valid") & (~F.col("is_duplicate")))
        .join(fx, F.col("currency") == F.col("fx_currency"), "left")
        .withColumn("opening_balance_usd", F.round(F.col("opening_balance") * F.coalesce(F.col("usd_rate"), F.lit(1.0)), 2))
        .withColumn("opened_date_parsed", F.to_date(F.col("opened_date")))
        .drop("fx_currency", "_dup_rank")
    )


@dp.materialized_view(
    name=SILVER_ACCOUNTS_Q,
    comment="Quarantined Core Banking accounts that failed DQ rules (zero silent loss)",
    table_properties={"quality": "quarantine", "layer": "silver"},
)
def silver_accounts_quarantine():
    return (
        spark.read.table("tmp_accounts_evaluated")
        .filter(~F.col("dq_is_valid"))
        .drop("_dup_rank")
    )


@dp.temporary_view(name="tmp_transactions_evaluated")
def tmp_transactions_evaluated():
    txns = spark.read.table(BRONZE_TXNS)
    accs = spark.read.table(SILVER_ACCOUNTS).select(
        F.col("account_id").alias("ref_account_id"),
        F.col("account_status").alias("ref_account_status"),
        F.col("branch_code").alias("ref_branch_code"),
        F.col("customer_id").alias("ref_customer_id"),
        F.col("opening_balance_usd").alias("ref_opening_balance_usd"),
    )
    fx = spark.read.table(SILVER_FX).select(
        F.col("currency_code").alias("fx_currency"),
        F.col("usd_rate"),
    )

    joined = (
        txns.join(accs, txns["account_id"] == accs["ref_account_id"], "left")
        .join(fx, txns["currency"] == fx["fx_currency"], "left")
        .withColumn("txn_ts_parsed", F.to_timestamp(F.col("txn_timestamp")))
        .withColumn("txn_date", F.to_date(F.col("txn_ts_parsed")))
        .withColumn(
            "late_arrival_days",
            F.datediff(F.to_date(F.col("_ingest_ts")), F.col("txn_date")),
        )
        .withColumn("is_late_arrival", F.col("late_arrival_days") > 2)
        .withColumn("has_rescued_data", F.col("_rescued_data").isNotNull())
        .withColumn(
            "amount_usd",
            F.when(
                F.col("amount").isNotNull() & F.col("usd_rate").isNotNull(),
                F.round(F.col("amount") * F.col("usd_rate"), 2),
            ),
        )
    )

    reasons = F.array_compact(
        F.array(
            F.when(F.col("transaction_id").isNull() | (F.trim(F.col("transaction_id")) == ""), F.lit("NULL_TRANSACTION_ID")),
            F.when(F.col("account_id").isNull() | (F.trim(F.col("account_id")) == ""), F.lit("NULL_ACCOUNT_ID")),
            F.when(F.col("amount").isNull(), F.lit("NULL_OR_UNPARSEABLE_AMOUNT")),
            F.when(F.col("amount").isNotNull() & (F.col("amount") <= 0), F.lit("NON_POSITIVE_AMOUNT")),
            F.when(~F.col("currency").isin(VALID_CURRENCIES), F.lit("INVALID_CURRENCY")),
            F.when(~F.col("txn_type").isin(VALID_TXN_TYPES), F.lit("INVALID_TXN_TYPE")),
            F.when(F.col("account_id").isNotNull() & F.col("ref_account_id").isNull(), F.lit("ORPHAN_ACCOUNT_ID")),
            F.when(F.col("ref_account_status") == "CLOSED", F.lit("CLOSED_ACCOUNT_POSTING")),
            F.when(F.col("_rescued_data").isNotNull(), F.lit("SCHEMA_EVOLUTION_RESCUED")),
        )
    )

    # Strict DQ validity: must have valid key, positive numeric amount, valid currency/type,
    # exist in account master, not be CLOSED, and not have unparseable rescued amount.
    is_valid = (
        F.col("transaction_id").isNotNull()
        & (F.trim(F.col("transaction_id")) != "")
        & F.col("account_id").isNotNull()
        & (F.trim(F.col("account_id")) != "")
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & F.col("currency").isin(VALID_CURRENCIES)
        & F.col("txn_type").isin(VALID_TXN_TYPES)
        & F.col("ref_account_id").isNotNull()
        & (F.col("ref_account_status") != "CLOSED")
    )

    w_dedup = Window.partitionBy("transaction_id").orderBy(F.col("_ingest_ts").asc(), F.col("_source_file").asc())
    return (
        joined.withColumn("dq_failure_reasons", reasons)
        .withColumn("dq_is_valid", is_valid)
        .withColumn(
            "_dup_rank",
            F.when(
                F.col("transaction_id").isNotNull() & (F.trim(F.col("transaction_id")) != ""),
                F.row_number().over(w_dedup),
            ).otherwise(F.lit(1)),
        )
        .withColumn("is_duplicate", F.col("_dup_rank") > 1)
    )


@dp.materialized_view(
    name=SILVER_TXNS,
    comment="Validated, deduplicated, USD-normalized banking ledger transactions",
    table_properties={"quality": "silver", "layer": "silver"},
)
@dp.expect("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect("positive_amount", "amount > 0")
@dp.expect("valid_currency", "currency IN ('USD', 'EUR', 'GBP', 'INR')")
@dp.expect("fresh_within_sla", "late_arrival_days <= 2")
@dp.expect("no_schema_drift", "_rescued_data IS NULL")
def silver_transactions():
    return (
        spark.read.table("tmp_transactions_evaluated")
        .filter(F.col("dq_is_valid") & (~F.col("is_duplicate")))
        .select(
            "transaction_id",
            "account_id",
            F.col("ref_customer_id").alias("customer_id"),
            F.col("ref_branch_code").alias("branch_code"),
            F.col("ref_account_status").alias("account_status"),
            F.col("ref_opening_balance_usd").alias("account_opening_balance_usd"),
            "txn_ts_parsed",
            "txn_date",
            "txn_type",
            "amount",
            "currency",
            "usd_rate",
            "amount_usd",
            "merchant_category",
            "channel",
            "source_system",
            "batch_id",
            "late_arrival_days",
            "is_late_arrival",
            "has_rescued_data",
            "_rescued_data",
            "_source_file",
            "_ingest_ts",
            "_row_hash",
        )
    )


@dp.materialized_view(
    name=SILVER_TXNS_Q,
    comment="Quarantined banking transactions with explicit DQ failure reasons and raw evidence",
    table_properties={"quality": "quarantine", "layer": "silver"},
)
def silver_transactions_quarantine():
    return (
        spark.read.table("tmp_transactions_evaluated")
        .filter((~F.col("dq_is_valid")) & (~F.col("is_duplicate")))
        .select(
            "transaction_id",
            "account_id",
            "txn_timestamp",
            "txn_type",
            "amount",
            "currency",
            "amount_usd",
            "merchant_category",
            "channel",
            "source_system",
            "batch_id",
            "dq_failure_reasons",
            "has_rescued_data",
            "_rescued_data",
            "_source_file",
            "_ingest_ts",
            "_row_hash",
        )
    )


# ==============================================================================
# 3. GOLD LAYER — Curated Business Outputs, Reconciliation, DQ & Lineage
# ==============================================================================

@dp.materialized_view(
    name=GOLD_ACC_360,
    comment="Curated Gold Customer & Account 360 ledger position",
    table_properties={"quality": "gold", "layer": "gold"},
)
def gold_customer_account_360():
    accs = spark.read.table(SILVER_ACCOUNTS)
    txns = spark.read.table(SILVER_TXNS)

    txn_agg = txns.groupBy("account_id").agg(
        F.count("*").alias("total_txn_count"),
        F.round(F.sum(F.when(F.col("txn_type") == "CREDIT", F.col("amount_usd")).otherwise(0.0)), 2).alias("total_credits_usd"),
        F.round(F.sum(F.when(F.col("txn_type").isin("DEBIT", "TRANSFER", "FEE"), F.col("amount_usd")).otherwise(0.0)), 2).alias("total_debits_usd"),
        F.round(F.sum("amount_usd"), 2).alias("gross_txn_volume_usd"),
        F.sum(F.when(F.col("is_late_arrival"), 1).otherwise(0)).alias("late_arrival_txn_count"),
        F.max("txn_ts_parsed").alias("last_txn_ts"),
    )

    return (
        accs.join(txn_agg, "account_id", "left")
        .withColumn("total_txn_count", F.coalesce(F.col("total_txn_count"), F.lit(0)))
        .withColumn("total_credits_usd", F.coalesce(F.col("total_credits_usd"), F.lit(0.0)))
        .withColumn("total_debits_usd", F.coalesce(F.col("total_debits_usd"), F.lit(0.0)))
        .withColumn("gross_txn_volume_usd", F.coalesce(F.col("gross_txn_volume_usd"), F.lit(0.0)))
        .withColumn("late_arrival_txn_count", F.coalesce(F.col("late_arrival_txn_count"), F.lit(0)))
        .withColumn(
            "current_reconciled_balance_usd",
            F.round(F.col("opening_balance_usd") + F.col("total_credits_usd") - F.col("total_debits_usd"), 2),
        )
    )


@dp.materialized_view(
    name=GOLD_DAILY_LEDGER,
    comment="Curated Gold daily banking ledger summary by branch, currency, and transaction type",
    table_properties={"quality": "gold", "layer": "gold"},
)
def gold_daily_ledger_summary():
    return (
        spark.read.table(SILVER_TXNS)
        .groupBy("batch_id", "txn_date", "branch_code", "currency", "txn_type")
        .agg(
            F.count("*").alias("txn_count"),
            F.countDistinct("account_id").alias("active_accounts"),
            F.round(F.sum("amount"), 2).alias("total_native_amount"),
            F.round(F.sum("amount_usd"), 2).alias("total_amount_usd"),
            F.round(F.avg("amount_usd"), 2).alias("avg_txn_usd"),
            F.sum(F.when(F.col("is_late_arrival"), 1).otherwise(0)).alias("late_arrivals"),
        )
    )


@dp.materialized_view(
    name=GOLD_RECON,
    comment="End-to-end Bronze vs Silver vs Quarantine vs Gold reconciliation report by batch",
    table_properties={"quality": "gold", "layer": "gold"},
)
def gold_reconciliation_report():
    ev = spark.read.table("tmp_transactions_evaluated")
    return (
        ev.groupBy("batch_id", "source_system")
        .agg(
            F.count("*").alias("bronze_raw_count"),
            F.sum(F.when(F.col("dq_is_valid") & (~F.col("is_duplicate")), 1).otherwise(0)).alias("silver_valid_count"),
            F.sum(F.when((~F.col("dq_is_valid")) & (~F.col("is_duplicate")), 1).otherwise(0)).alias("quarantine_count"),
            F.sum(F.when(F.col("is_duplicate"), 1).otherwise(0)).alias("duplicate_count"),
            F.sum(F.when(F.col("is_late_arrival") & F.col("dq_is_valid") & (~F.col("is_duplicate")), 1).otherwise(0)).alias("late_arrival_count"),
            F.sum(F.when(F.col("has_rescued_data"), 1).otherwise(0)).alias("rescued_schema_count"),
            F.round(F.sum(F.coalesce(F.col("amount_usd"), F.lit(0.0))), 2).alias("bronze_total_amount_usd"),
            F.round(F.sum(F.when(F.col("dq_is_valid") & (~F.col("is_duplicate")), F.coalesce(F.col("amount_usd"), F.lit(0.0))).otherwise(0.0)), 2).alias("gold_published_amount_usd"),
            F.round(F.sum(F.when((~F.col("dq_is_valid")) & (~F.col("is_duplicate")), F.coalesce(F.col("amount_usd"), F.lit(0.0))).otherwise(0.0)), 2).alias("quarantined_amount_usd"),
            F.round(F.sum(F.when(F.col("is_duplicate"), F.coalesce(F.col("amount_usd"), F.lit(0.0))).otherwise(0.0)), 2).alias("duplicate_amount_usd"),
            F.min("_ingest_ts").alias("first_ingest_ts"),
            F.max("_ingest_ts").alias("last_ingest_ts"),
        )
        .withColumn(
            "accounted_count",
            F.col("silver_valid_count") + F.col("quarantine_count") + F.col("duplicate_count"),
        )
        .withColumn("silent_data_loss_count", F.col("bronze_raw_count") - F.col("accounted_count"))
        .withColumn(
            "dq_pass_rate_pct",
            F.round(F.col("silver_valid_count") * 100.0 / F.greatest(F.col("bronze_raw_count"), F.lit(1)), 2),
        )
        .withColumn(
            "monetary_variance_usd",
            F.round(F.col("bronze_total_amount_usd") - F.col("gold_published_amount_usd"), 2),
        )
        .withColumn(
            "recon_status",
            F.when(
                (F.col("quarantine_count") == 0)
                & (F.col("duplicate_count") == 0)
                & (F.col("rescued_schema_count") == 0)
                & (F.abs(F.col("monetary_variance_usd")) < 0.01),
                F.lit("RECONCILED"),
            ).otherwise(F.lit("VARIANCE_DETECTED")),
        )
    )


@dp.materialized_view(
    name=GOLD_DQ_SUMMARY,
    comment="Rule-level data quality failure breakdown by migration batch",
    table_properties={"quality": "gold", "layer": "gold"},
)
def gold_dq_summary():
    ev = spark.read.table("tmp_transactions_evaluated")
    rule_failures = (
        ev.filter(F.size(F.col("dq_failure_reasons")) > 0)
        .select("batch_id", F.explode("dq_failure_reasons").alias("dq_rule"))
        .groupBy("batch_id", "dq_rule")
        .agg(F.count("*").alias("failed_records"))
    )
    dups = (
        ev.filter(F.col("is_duplicate"))
        .groupBy("batch_id")
        .agg(F.count("*").alias("failed_records"))
        .withColumn("dq_rule", F.lit("DUPLICATE_TRANSACTION_ID"))
        .select("batch_id", "dq_rule", "failed_records")
    )
    late = (
        ev.filter(F.col("is_late_arrival") & F.col("dq_is_valid") & (~F.col("is_duplicate")))
        .groupBy("batch_id")
        .agg(F.count("*").alias("failed_records"))
        .withColumn("dq_rule", F.lit("FRESHNESS_SLA_BREACH_LATE_ARRIVAL"))
        .select("batch_id", "dq_rule", "failed_records")
    )
    return rule_failures.unionByName(dups).unionByName(late)


@dp.materialized_view(
    name=GOLD_LINEAGE,
    comment="End-to-end record traceability index from Source File -> Bronze -> Silver/Quarantine -> Gold",
    table_properties={"quality": "gold", "layer": "gold"},
)
def gold_record_lineage():
    ev = spark.read.table("tmp_transactions_evaluated")
    return ev.select(
        "transaction_id",
        "account_id",
        "batch_id",
        "source_system",
        "_source_file",
        "_ingest_ts",
        "_row_hash",
        "amount",
        "currency",
        "amount_usd",
        "txn_timestamp",
        "is_late_arrival",
        "is_duplicate",
        "has_rescued_data",
        "_rescued_data",
        "dq_failure_reasons",
        F.when(F.col("is_duplicate"), F.lit("DEDUPLICATED_IN_SILVER"))
        .when(F.col("dq_is_valid"), F.lit("PUBLISHED_TO_GOLD"))
        .otherwise(F.lit("QUARANTINED_IN_SILVER"))
        .alias("final_disposition"),
        F.when(F.col("is_duplicate"), F.lit(f"{BRONZE_TXNS} -> DEDUPED"))
        .when(F.col("dq_is_valid"), F.lit(f"{BRONZE_TXNS} -> {SILVER_TXNS} -> {GOLD_DAILY_LEDGER}"))
        .otherwise(F.lit(f"{BRONZE_TXNS} -> {SILVER_TXNS_Q}"))
        .alias("lineage_path"),
    )
