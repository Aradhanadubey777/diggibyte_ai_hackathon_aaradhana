"""
DE-028: Historical Data Migration Factory — FastAPI Backend
Serves a modern single-page SaaS governance console and JSON REST APIs backed by
Databricks Serverless SQL Warehouse with On-Behalf-Of User Authorization.
"""

import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from databricks import sql
from databricks.sdk.core import Config
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

CATALOG = os.getenv("DATABRICKS_CATALOG", "aradhana_dubey")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "200d41059a57b7c0")
STATIC_DIR = Path(__file__).parent / "static"

app = FastAPI(title="Banking Migration Factory Governance API", version="1.0.0")


def _serialize(val: Any) -> Any:
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, datetime):
        return val.isoformat()
    return val


def _get_connection(request: Request):
    cfg = Config()
    user_token = request.headers.get("x-forwarded-access-token")
    http_path = f"/sql/1.0/warehouses/{WAREHOUSE_ID}"
    if user_token:
        return sql.connect(
            server_hostname=cfg.host,
            http_path=http_path,
            access_token=user_token,
        )
    return sql.connect(
        server_hostname=cfg.host,
        http_path=http_path,
        credentials_provider=lambda: cfg.authenticate,
    )


def _query(request: Request, stmt: str) -> list[dict]:
    conn = _get_connection(request)
    try:
        with conn.cursor() as cur:
            cur.execute(stmt)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description] if cur.description else []
            return [{c: _serialize(v) for c, v in zip(cols, r)} for r in rows]
    finally:
        conn.close()


def _execute(request: Request, stmt: str) -> None:
    conn = _get_connection(request)
    try:
        with conn.cursor() as cur:
            cur.execute(stmt)
    finally:
        conn.close()


def _esc(val: str) -> str:
    return str(val).replace("'", "''")


class ApprovalRequest(BaseModel):
    batch_id: str = Field(..., min_length=1)
    action_type: str = Field(..., min_length=1)
    execution_mode: str = Field(..., min_length=1)
    decision: str = Field(..., min_length=1)
    operator_email: str = Field(..., min_length=1)
    operator_comment: str = Field(..., min_length=1)
    evidence_snapshot: str = Field(default="{}")


@app.get("/", response_class=HTMLResponse)
def index():
    html_path = STATIC_DIR / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/api/meta")
def api_meta(request: Request):
    return {
        "catalog": CATALOG,
        "warehouse_id": WAREHOUSE_ID,
        "operator_email": request.headers.get("x-forwarded-email", "aradhana.dubey@diggibyte.com"),
    }


@app.get("/api/overview")
def api_overview(request: Request):
    try:
        recon = _query(request, f"SELECT * FROM {CATALOG}.gold.vw_pbi_reconciliation ORDER BY batch_id")
        dq_rules = _query(request, f"SELECT batch_id, dq_rule, failed_records FROM {CATALOG}.gold.gold_dq_summary ORDER BY failed_records DESC")
        model_eval = _query(
            request,
            f"SELECT evaluation_scope, model_name, evaluated_records, true_positives, "
            f"false_positives, false_negatives, precision, recall, f1_score "
            f"FROM {CATALOG}.gold.gold_model_evaluation ORDER BY evaluation_scope",
        )
        return {"reconciliation": recon, "dq_rules": dq_rules, "model_evaluation": model_eval}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/triage")
def api_triage(request: Request):
    try:
        briefs = _query(
            request,
            f"SELECT batch_id, model_used, root_cause_category, severity, operational_risk_score, "
            f"monetary_variance_usd, executive_summary, evidence_citations, recommended_next_action, "
            f"raw_evidence_json, generated_at "
            f"FROM {CATALOG}.gold.gold_ai_incident_briefs ORDER BY operational_risk_score DESC",
        )
        approvals = _query(
            request,
            f"SELECT approval_id, batch_id, action_type, execution_mode, decision, "
            f"operator_email, operator_comment, decided_at "
            f"FROM {CATALOG}.gold.gold_remediation_approvals ORDER BY decided_at DESC LIMIT 30",
        )
        return {"briefs": briefs, "approvals": approvals}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/approvals")
def api_create_approval(payload: ApprovalRequest, request: Request):
    try:
        approval_id = f"APR-{uuid.uuid4().hex[:8].upper()}"
        now_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        stmt = f"""
            INSERT INTO {CATALOG}.gold.gold_remediation_approvals
            VALUES (
                '{_esc(approval_id)}',
                '{_esc(payload.batch_id)}',
                'BATCH_LEVEL',
                '{_esc(payload.action_type)}',
                '{_esc(payload.execution_mode)}',
                '{_esc(payload.decision)}',
                '{_esc(payload.operator_email)}',
                '{_esc(payload.operator_comment)}',
                '{_esc(payload.evidence_snapshot)}',
                TIMESTAMP '{now_ts}'
            )
        """
        _execute(request, stmt)
        return {"status": "ok", "approval_id": approval_id, "decided_at": now_ts}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/exceptions")
def api_exceptions(request: Request):
    try:
        quarantine = _query(
            request,
            f"SELECT batch_id, transaction_id, account_id, txn_type, amount, currency, "
            f"failure_reasons, has_rescued_data, _rescued_data, _source_file "
            f"FROM {CATALOG}.gold.vw_pbi_dq_exceptions ORDER BY batch_id DESC, transaction_id LIMIT 150",
        )
        anomalies = _query(
            request,
            f"SELECT batch_id, transaction_id, account_id, branch_code, amount_usd, "
            f"amount_usd_zscore, late_arrival_days, anomaly_score, risk_level, top_risk_drivers "
            f"FROM {CATALOG}.gold.vw_pbi_anomaly_risk "
            f"WHERE is_ml_anomaly = true ORDER BY anomaly_score DESC LIMIT 150",
        )
        return {"quarantine": quarantine, "anomalies": anomalies}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/lineage")
def api_lineage(request: Request, q: str = Query(..., min_length=1)):
    try:
        safe_q = _esc(q.strip())
        rows = _query(
            request,
            f"SELECT transaction_id, account_id, batch_id, final_disposition, lineage_path, "
            f"amount, currency, amount_usd, is_duplicate, is_late_arrival, has_rescued_data, "
            f"concat_ws(', ', dq_failure_reasons) AS dq_failure_reasons, _rescued_data, "
            f"_source_file, _ingest_ts, _row_hash "
            f"FROM {CATALOG}.gold.gold_record_lineage "
            f"WHERE transaction_id = '{safe_q}' OR account_id = '{safe_q}' "
            f"ORDER BY _ingest_ts ASC LIMIT 50",
        )
        return {"query": q, "records": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
