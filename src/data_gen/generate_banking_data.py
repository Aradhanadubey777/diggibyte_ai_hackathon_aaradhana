"""
Synthetic Banking Historical Data Generator & Controlled Fault Injector
DE-028: Historical Data Migration Factory - Banking Edition 28

Generates deterministic, zero-PII synthetic banking data modeled on standard
Kaggle Banking / PaySim schemas across 3 representative formats:
  1. Core Banking Accounts & Customer Master (CSV)
  2. Partner Payment & Ledger Transactions (JSON / NDJSON)
  3. Regulatory FX & Branch Reference Data (Parquet)

Supports two modes:
  - baseline:        Batch 1 happy path (~500 accounts, 5,000 transactions, FX ref)
  - fault_injection: Batch 2 controlled faults (schema evolution, duplicates,
                     late arrivals, malformed values, orphan accounts, ML anomalies)
"""

import argparse
import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    pd = None

FIRST_NAMES = [
    "Aarav", "Priya", "Rohan", "Ananya", "Vikram", "Meera", "Kabir", "Neha",
    "Daniel", "Sophia", "Liam", "Olivia", "Ethan", "Chloe", "Noah", "Maya",
    "Lucas", "Hannah", "Arjun", "Diya", "Marcus", "Elena", "Kenji", "Sana",
]
LAST_NAMES = [
    "Sharma", "Patel", "Nair", "Iyer", "Verma", "Kapoor", "Desai", "Mehta",
    "Miller", "Chen", "Brooks", "Carter", "Bennett", "Foster", "Reed", "Ward",
    "Kim", "Tanaka", "Silva", "Rossi", "Keller", "Bauer", "Singh", "Rao",
]
BRANCHES = [
    ("BR-NYC", "New York Core", "USD"),
    ("BR-LON", "London EMEA", "GBP"),
    ("BR-FRA", "Frankfurt EU", "EUR"),
    ("BR-MUM", "Mumbai APAC", "INR"),
    ("BR-SGP", "Singapore Hub", "USD"),
]
ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "BUSINESS", "WEALTH"]
TXN_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE"]
MERCHANT_CATS = ["PAYROLL", "RETAIL", "WIRE_TRANSFER", "UTILITIES", "TREASURY", "ATM", "LOAN_REPAY"]
CHANNELS = ["ONLINE", "BRANCH", "API_PARTNER", "SWIFT", "ATM"]

FX_RATES = [
    {"currency_code": "USD", "usd_rate": 1.0000, "effective_date": "2026-12-19", "source_system": "TREASURY_FX_FEED", "batch_id": "BATCH_20261219_001"},
    {"currency_code": "EUR", "usd_rate": 1.0850, "effective_date": "2026-12-19", "source_system": "TREASURY_FX_FEED", "batch_id": "BATCH_20261219_001"},
    {"currency_code": "GBP", "usd_rate": 1.2720, "effective_date": "2026-12-19", "source_system": "TREASURY_FX_FEED", "batch_id": "BATCH_20261219_001"},
    {"currency_code": "INR", "usd_rate": 0.0119, "effective_date": "2026-12-19", "source_system": "TREASURY_FX_FEED", "batch_id": "BATCH_20261219_001"},
]

REF_NOW = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)


def _ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def _generate_base_accounts(rng: random.Random, count: int = 500, batch_id: str = "BATCH_20261219_001"):
    accounts = []
    for i in range(1, count + 1):
        branch_code, _, currency = rng.choice(BRANCHES)
        status_roll = rng.random()
        if status_roll < 0.92:
            status = "ACTIVE"
        elif status_roll < 0.97:
            status = "DORMANT"
        else:
            status = "CLOSED"

        opened_days_ago = rng.randint(180, 2900)
        opened_date = (REF_NOW - timedelta(days=opened_days_ago)).strftime("%Y-%m-%d")
        base_bal = round(rng.uniform(2500.0, 180000.0), 2)
        if currency == "INR":
            base_bal = round(base_bal * 80.0, 2)

        accounts.append({
            "account_id": f"ACC-{100000 + i}",
            "customer_id": f"CUST-{50000 + i}",
            "customer_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "account_type": rng.choice(ACCOUNT_TYPES),
            "branch_code": branch_code,
            "currency": currency,
            "opening_balance": base_bal,
            "account_status": status,
            "opened_date": opened_date,
            "source_system": "LEGACY_CORE_ERP",
            "batch_id": batch_id,
        })
    return accounts


def _write_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    _ensure_dir(path.parent)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _write_ndjson(path: Path, rows: list[dict]) -> None:
    _ensure_dir(path.parent)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def _write_parquet(path: Path, rows: list[dict]) -> None:
    _ensure_dir(path.parent)
    if pd is not None:
        df = pd.DataFrame(rows)
        df.to_parquet(path, index=False)
    else:
        # Fallback when running inside PySpark without pandas/pyarrow
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        spark.createDataFrame(rows).coalesce(1).write.mode("overwrite").parquet(str(path.parent))


def generate_baseline(output_root: Path) -> dict:
    rng = random.Random(42)
    batch_id = "BATCH_20261219_001"

    # 1. Parquet FX Reference
    fx_path = output_root / "fx_ref" / "fx_rates_batch_001.parquet"
    _write_parquet(fx_path, FX_RATES)

    # 2. CSV Core Banking Accounts
    accounts = _generate_base_accounts(rng, count=500, batch_id=batch_id)
    acc_fields = [
        "account_id", "customer_id", "customer_name", "account_type",
        "branch_code", "currency", "opening_balance", "account_status",
        "opened_date", "source_system", "batch_id",
    ]
    acc_path = output_root / "accounts" / "accounts_batch_001.csv"
    _write_csv(acc_path, accounts, acc_fields)

    # 3. JSON Partner Payment Transactions (clean baseline on ACTIVE/DORMANT accounts)
    valid_accounts = [a for a in accounts if a["account_status"] != "CLOSED"]
    txns = []
    for i in range(1, 5001):
        acc = rng.choice(valid_accounts)
        # Normal business hours within last 36 hours (passes 2-day freshness SLA)
        hours_ago = rng.uniform(0.5, 36.0)
        ts = REF_NOW - timedelta(hours=hours_ago)
        # Keep baseline amounts realistic per currency
        amt = round(rng.lognormvariate(5.8, 0.85), 2)
        amt = max(12.50, min(amt, 18000.00))
        if acc["currency"] == "INR":
            amt = round(amt * 82.0, 2)

        txns.append({
            "transaction_id": f"TXN-20261219-{i:06d}",
            "account_id": acc["account_id"],
            "txn_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": rng.choices(TXN_TYPES, weights=[0.42, 0.35, 0.18, 0.05])[0],
            "amount": amt,
            "currency": acc["currency"],
            "merchant_category": rng.choice(MERCHANT_CATS),
            "channel": rng.choice(CHANNELS),
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })

    txn_path = output_root / "transactions" / "txns_batch_001.json"
    _write_ndjson(txn_path, txns)

    summary = {
        "mode": "baseline",
        "batch_id": batch_id,
        "fx_ref_rows": len(FX_RATES),
        "accounts_rows": len(accounts),
        "transactions_rows": len(txns),
    }
    print(json.dumps(summary, indent=2))
    return summary


def generate_fault_injection(output_root: Path) -> dict:
    rng_base = random.Random(42)
    base_accounts = _generate_base_accounts(rng_base, count=500, batch_id="BATCH_20261219_001")
    active_accounts = [a for a in base_accounts if a["account_status"] == "ACTIVE"]
    closed_accounts = [a for a in base_accounts if a["account_status"] == "CLOSED"]

    rng = random.Random(2026)
    batch_id = "BATCH_20261219_002_FAULT"

    # 1. Faulty Accounts CSV (10 new valid + 5 duplicates + 3 malformed + extra column legacy_branch_tier)
    acc_rows = []
    for i in range(501, 511):
        branch_code, _, currency = rng.choice(BRANCHES)
        acc_rows.append({
            "account_id": f"ACC-{100000 + i}",
            "customer_id": f"CUST-{50000 + i}",
            "customer_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "account_type": rng.choice(ACCOUNT_TYPES),
            "branch_code": branch_code,
            "currency": currency,
            "opening_balance": round(rng.uniform(5000.0, 95000.0), 2),
            "account_status": "ACTIVE",
            "opened_date": "2026-12-18",
            "source_system": "LEGACY_CORE_ERP",
            "batch_id": batch_id,
            "legacy_branch_tier": "TIER_1",  # Schema evolution column!
        })
    # 5 duplicate accounts from Batch 1
    for a in base_accounts[:5]:
        dup = dict(a)
        dup["batch_id"] = batch_id
        dup["legacy_branch_tier"] = "TIER_1"
        acc_rows.append(dup)
    # 3 malformed accounts (null account_id / invalid currency / negative balance)
    acc_rows.extend([
        {
            "account_id": "",
            "customer_id": "CUST-99001",
            "customer_name": "Null Key Account",
            "account_type": "CHECKING",
            "branch_code": "BR-NYC",
            "currency": "USD",
            "opening_balance": 1200.0,
            "account_status": "ACTIVE",
            "opened_date": "2026-12-18",
            "source_system": "LEGACY_CORE_ERP",
            "batch_id": batch_id,
            "legacy_branch_tier": "TIER_2",
        },
        {
            "account_id": "ACC-100998",
            "customer_id": "CUST-99002",
            "customer_name": "Bad Currency Account",
            "account_type": "SAVINGS",
            "branch_code": "BR-LON",
            "currency": "XXX",
            "opening_balance": 5000.0,
            "account_status": "ACTIVE",
            "opened_date": "2026-12-18",
            "source_system": "LEGACY_CORE_ERP",
            "batch_id": batch_id,
            "legacy_branch_tier": "TIER_2",
        },
        {
            "account_id": "ACC-100999",
            "customer_id": "CUST-99003",
            "customer_name": "Negative Balance Account",
            "account_type": "BUSINESS",
            "branch_code": "BR-FRA",
            "currency": "EUR",
            "opening_balance": -25000.0,
            "account_status": "ACTIVE",
            "opened_date": "2026-12-18",
            "source_system": "LEGACY_CORE_ERP",
            "batch_id": batch_id,
            "legacy_branch_tier": "TIER_2",
        },
    ])

    acc_fields = [
        "account_id", "customer_id", "customer_name", "account_type",
        "branch_code", "currency", "opening_balance", "account_status",
        "opened_date", "source_system", "batch_id", "legacy_branch_tier",
    ]
    _write_csv(output_root / "accounts" / "accounts_batch_002_fault.csv", acc_rows, acc_fields)

    # 2. Faulty Transactions JSON (~600 records across 6 distinct categories)
    txns = []
    ground_truth = []
    seq = 5001

    def next_txn_id():
        nonlocal seq
        tid = f"TXN-20261219-{seq:06d}"
        seq += 1
        return tid

    # (a) 420 clean valid transactions
    for _ in range(420):
        acc = rng.choice(active_accounts)
        ts = REF_NOW - timedelta(hours=rng.uniform(0.5, 24.0))
        amt = round(max(15.0, min(rng.lognormvariate(5.8, 0.8), 15000.0)), 2)
        if acc["currency"] == "INR":
            amt = round(amt * 82.0, 2)
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": rng.choices(TXN_TYPES, weights=[0.42, 0.35, 0.18, 0.05])[0],
            "amount": amt,
            "currency": acc["currency"],
            "merchant_category": rng.choice(MERCHANT_CATS),
            "channel": rng.choice(CHANNELS),
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 0, "fault_category": "NORMAL"})

    # (b) 40 duplicate batch replays (25 replayed from Batch 1 + 15 within Batch 2)
    for k in range(1, 26):
        acc = active_accounts[k % len(active_accounts)]
        txns.append({
            "transaction_id": f"TXN-20261219-{k:06d}",  # Exact duplicate of Batch 1!
            "account_id": acc["account_id"],
            "txn_timestamp": (REF_NOW - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "DEBIT",
            "amount": 250.00,
            "currency": acc["currency"],
            "merchant_category": "RETAIL",
            "channel": "API_PARTNER",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
    for dup_src in txns[:15]:
        txns.append(dict(dup_src))

    # (c) 30 late-arriving records (15 to 45 days old)
    for _ in range(30):
        acc = rng.choice(active_accounts)
        ts = REF_NOW - timedelta(days=rng.randint(15, 45))
        amt = round(rng.uniform(250.0, 6500.0), 2)
        if acc["currency"] == "INR":
            amt = round(amt * 82.0, 2)
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "TRANSFER",
            "amount": amt,
            "currency": acc["currency"],
            "merchant_category": "WIRE_TRANSFER",
            "channel": "SWIFT",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "LATE_ARRIVAL"})

    # (d) 35 malformed / invalid domain records (Quarantine targets)
    for i in range(10):  # Negative amounts
        acc = rng.choice(active_accounts)
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": (REF_NOW - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "CREDIT",
            "amount": -round(rng.uniform(100.0, 4500.0), 2),
            "currency": acc["currency"],
            "merchant_category": "RETAIL",
            "channel": "API_PARTNER",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "NEGATIVE_AMOUNT"})

    for i in range(8):  # Null account_id
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": None,
            "txn_timestamp": (REF_NOW - timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "DEBIT",
            "amount": round(rng.uniform(50.0, 900.0), 2),
            "currency": "USD",
            "merchant_category": "UTILITIES",
            "channel": "ONLINE",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "NULL_ACCOUNT_ID"})

    for i in range(7):  # Invalid currency XXX
        acc = rng.choice(active_accounts)
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": (REF_NOW - timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "TRANSFER",
            "amount": round(rng.uniform(400.0, 2200.0), 2),
            "currency": "XXX",
            "merchant_category": "TREASURY",
            "channel": "SWIFT",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "INVALID_CURRENCY"})

    for i in range(10):  # Posted to CLOSED accounts
        acc = closed_accounts[i % len(closed_accounts)]
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": (REF_NOW - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "DEBIT",
            "amount": round(rng.uniform(150.0, 3200.0), 2),
            "currency": acc["currency"],
            "merchant_category": "WIRE_TRANSFER",
            "channel": "BRANCH",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "CLOSED_ACCOUNT_POSTING"})

    # (e) 25 Schema evolution records (unexpected column legacy_swift_code; 10 also have unparseable string amount)
    for i in range(25):
        acc = rng.choice(active_accounts)
        tid = next_txn_id()
        bad_amt = "ERR_AMT" if i < 10 else round(rng.uniform(500.0, 3000.0), 2)
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": (REF_NOW - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "TRANSFER",
            "amount": bad_amt,
            "currency": acc["currency"],
            "merchant_category": "WIRE_TRANSFER",
            "channel": "SWIFT",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
            "legacy_swift_code": f"SWFT-IND-{900 + i}",  # Unexpected evolving column!
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "SCHEMA_EVOLUTION"})

    # (f) 25 Orphan account transactions (reconciliation drift!)
    for i in range(25):
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": f"ACC-9999{i:02d}",  # Non-existent account!
            "txn_timestamp": (REF_NOW - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "TRANSFER",
            "amount": 500.00,  # 25 * $500 = $12,500 intentional orphan variance!
            "currency": "USD",
            "merchant_category": "WIRE_TRANSFER",
            "channel": "API_PARTNER",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "ORPHAN_ACCOUNT"})

    # (g) 25 Statistical / Behavioral ML Anomalies (valid schema & DQ, extreme high-value off-hours spikes)
    burst_accounts = active_accounts[:5]
    for i in range(25):
        acc = burst_accounts[i % len(burst_accounts)]
        # 02:00 - 03:59 UTC off-hours spike + 25x-50x normal amount
        ts = datetime(2026, 12, 19, 2, rng.randint(0, 59), rng.randint(0, 59), tzinfo=timezone.utc)
        amt = round(rng.uniform(75000.0, 220000.0), 2)
        if acc["currency"] == "INR":
            amt = round(amt * 82.0, 2)
        tid = next_txn_id()
        txns.append({
            "transaction_id": tid,
            "account_id": acc["account_id"],
            "txn_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "txn_type": "TRANSFER",
            "amount": amt,
            "currency": acc["currency"],
            "merchant_category": "WIRE_TRANSFER",
            "channel": "SWIFT",
            "source_system": "PARTNER_PAYMENT_GW",
            "batch_id": batch_id,
        })
        ground_truth.append({"transaction_id": tid, "batch_id": batch_id, "is_injected_anomaly": 1, "fault_category": "ML_HIGH_VALUE_ANOMALY"})

    _write_ndjson(output_root / "transactions" / "txns_batch_002_fault.json", txns)
    _write_ndjson(output_root / "ground_truth" / "fault_labels_batch_002.json", ground_truth)

    summary = {
        "mode": "fault_injection",
        "batch_id": batch_id,
        "accounts_rows": len(acc_rows),
        "transactions_rows": len(txns),
        "ground_truth_labels": len(ground_truth),
    }
    print(json.dumps(summary, indent=2))
    return summary


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic banking migration datasets")
    parser.add_argument("--mode", choices=["baseline", "fault_injection", "both"], default="baseline")
    parser.add_argument("--output-root", default="/Volumes/aradhana_dubey/landing/source_files")
    args, _ = parser.parse_known_args()

    out = Path(args.output_root)
    if args.mode in ("baseline", "both"):
        generate_baseline(out)
    if args.mode in ("fault_injection", "both"):
        generate_fault_injection(out)


if __name__ == "__main__":
    main()
