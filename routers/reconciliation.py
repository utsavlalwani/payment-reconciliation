"""
Reconciliation Management endpoints.

Finance team uploads the daily settlement file and triggers reconciliation. Also provides the reconciliation history for auditing.
"""

import csv, io, logging, datetime, time
from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Depends, HTTPException, UploadFile, File, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from dependencies import get_db, require_role
from models import SettlementRecord
from schemas.reconciliation import SettlementFileUpload, SettlementRow, ReconciliationResult
from services.reconciliation_engine import ReconciliationEngine
from services.metrics import reconciliation_run_duration

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post(
    "/run",
    response_model=ReconciliationResult,
    summary="Trigger reconciliation by uploading a settlement CSV -- finance/admin only",
)
async def run_reconciliation(
    settlement_date: datetime.date = Query(...),
    file: UploadFile = File(..., description="Settlement CSV from payment gateway"),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "finance")),
):
    if file.content_type not in ("text/csv", "application/vnd.ms-excel", "text/plain"):
        raise HTTPException(
            status_code=415,
            detail="Settlement file must be a CSV.",
        )

    content = await file.read()
    rows = _parse_settlement_csv(content.decode("utf-8"))

    if not rows:
        raise HTTPException(
            status_code=400,
            detail="Settlement file is empty or could not be parsed.",
        )

    # Persisting settlement records for audit
    for row in rows:
        record = SettlementRecord(
            settlement_date=settlement_date,
            transaction_id=row.transaction_id,
            loan_id=row.loan_id,
            settled_amount=row.settled_amount,
            gateway_fee=row.gateway_fee,
            net_amount=row.net_amount,
        )
        db.add(record)

    await db.flush()

    # Running reconciliation
    start = time.perf_counter()
    engine = ReconciliationEngine()
    result = await engine.run(db, settlement_date, rows)
    reconciliation_run_duration.observe(time.perf_counter() - start)

    await db.commit()

    logger.info(
        f"Reconciliation completed by {current_user['user_id']}: "
        f"date={settlement_date} matched={result.matched} "
        f"exceptions={result.exceptions_raised}"
    )

    return result


def _parse_settlement_csv(content: str) -> list[SettlementRow]:
    """
    Parses the gateway settlement CSV.

    Expected columns (case-insensitive):
        transaction_id, loan_id, settled_amount, gateway_fee, net_amount

    Returns list of SettlementRow objects.
    """
    rows = []
    reader = csv.DictReader(io.StringIO(content))

    # Normalising column names -- gateways sometimes add spaces or change case
    reader.fieldnames = [
        f.strip().lower().replace(" ", "_")
        for f in (reader.fieldnames or [])
    ]

    for i, row in enumerate(reader, start=2):
        try:
            rows.append(SettlementRow(
                transaction_id=row["transaction_id"].strip(),
                loan_id=row["loan_id"].strip(),
                settled_amount=Decimal(row["settled_amount"].strip()),
                gateway_fee=Decimal((row.get("gateway_fee", "0") or "0").strip()),
                net_amount=Decimal(row["net_amount"].strip()),
            ))
        except (KeyError, ValueError, InvalidOperation) as exc:
            logger.warning(f"Skipping malformed settlement CSV row {i}: {exc}")
            continue

    return rows
    