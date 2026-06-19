"""
Exception Management endpoints.

Ops agents use these to view, assign, and resolve reconciliation exceptions.
Each exception has a 24-hour SLA from creation to resolution.
"""

import logging, datetime
from uuid import UUID
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from dependencies import get_db, require_role
from models import ReconciliationException, ExceptionStatus
from schemas.reconciliation import ExceptionResponse, ExceptionResolve

logger = logging.getLogger(__name__)
router = APIRouter()


@router.get(
    "/",
    response_model=list[ExceptionResponse],
    summary="List reconciliation exceptions -- ops/admin/finance only",
)
async def list_exceptions(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=200),
    status_filter: Optional[ExceptionStatus] = Query(default=None, alias="status"),
    reconciliation_date: Optional[datetime.date] = Query(default=None),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops", "finance")),
):
    query = select(ReconciliationException)
    if status_filter:
        query = query.where(ReconciliationException.status == status_filter)
    if reconciliation_date:
        query = query.where(ReconciliationException.reconciliation_date == reconciliation_date)

    result = await db.execute(
        query
        .order_by(ReconciliationException.created_at.asc())     # oldest first (SLA priority)
        .offset((page - 1) * page_size)
        .limit(page_size)
    )
    return [ExceptionResponse.model_validate(e) for e in result.scalars().all()]


@router.get(
    "/{exception_id}",
    response_model=ExceptionResponse,
    summary="Get a single reconciliation exception",
)
async def get_execution(
    exception_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops", "finance")),
):
    result = await db.execute(
        select(ReconciliationException).where(
            ReconciliationException.id == exception_id
        )
    )
    exc = result.scalar_one_or_none()
    if not exc:
        raise HTTPException(status_code=404, detail="Exception not found.")
    return exc


@router.patch(
    "/{exception_id}/resolve",
    response_model=ExceptionResponse,
    summary="Resolve or waive an exception -- ops/admin only",
)
async def resolve_exception(
    exception_id: UUID,
    payload: ExceptionResolve,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops")),
):
    result = await db.execute(
        select(ReconciliationException).where(
            ReconciliationException.id == exception_id
        )
    )
    exc = result.scalar_one_or_none()
    if not exc:
        raise HTTPException(status_code=404, detail="Exception not found.")
    if exc.status in (ExceptionStatus.RESOLVED, ExceptionStatus.WAIVED):
        raise HTTPException(
            status_code=400,
            detail=f"Exception is already '{exc.status.value}'.",
        )

    exc.status = payload.status
    exc.resolution_notes = payload.resolution_notes
    exc.assigned_to = payload.assigned_to or current_user["user_id"]
    exc.resolved_at = datetime.datetime.utcnow()

    await db.flush()
    await db.refresh(exc)

    logger.info(
        f"Exception {exception_id} resolved by {current_user['user_id']}: "
        f"{payload.status.value}"
    )
    return exc


@router.get(
    "/summary/sla",
    summary="SLA summary -- how many exceptions are past the 24hr SLA",
)
async def sla_summary(
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops", "finance")),
):
    from config import settings
    sla_cutoff = datetime.datetime.utcnow() - datetime.timedelta(
        hours=settings.EXCEPTION_RESOLUTION_SLA_HOURS
    )

    total_open = await db.execute(
        select(func.count()).where(
            ReconciliationException.status == ExceptionStatus.OPEN
        )
    )
    breached = await db.execute(
        select(func.count()).where(
            ReconciliationException.status == ExceptionStatus.OPEN,
            ReconciliationException.created_at < sla_cutoff,
        )
    )

    return {
        "total_open": total_open.scalar(),
        "sla_breached": breached.scalar(),
        "sla_hours": settings.EXCEPTION_RESOLUTION_SLA_HOURS,
    }

