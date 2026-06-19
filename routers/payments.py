"""
Payment reporting endpoints.

These are READ endpoints -- they give ops and finance teams visibility into payment processing. The actual processing is done by the Kafka consumer.

One extra endpoint: POST /simulate -- injects a mock event into the processing pipeline for local testing without a real Kafka broker.
"""

import logging
from uuid import UUID
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from dependencies import get_db, get_current_user, require_role
from models import PaymentEvent, PaymentStatus, LoanAccount
from schemas.payment import PaymentEventResponse, LoanAccountResponse, PaymentSummary, PaginatedPayments, SimulatePaymentRequest
from services.consumer import consumer

logger = logging.getLogger(__name__)
router = APIRouter()


@router.get(
    "/",
    response_model=PaginatedPayments,
    summary="List payment events -- ops/admin only",
)
async def list_payments(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=200),
    loan_id: Optional[str] = Query(default=None),
    status_filter: Optional[PaymentStatus] = Query(default=None),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops", "finance")),
):
    query = select(PaymentEvent)
    if loan_id:
        query = query.where(PaymentEvent.loan_id == loan_id)
    if status_filter:
        query = query.where(PaymentEvent.status == status_filter)

    count_result = await db.execute(
        select(func.count()).select_from(query.subquery())
    )
    total = count_result.scalar()

    result = await db.execute(
        query
        .order_by(PaymentEvent.consumed_at.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
    )

    return PaginatedPayments(
        total=total,
        page=page,
        page_size=page_size,
        items=[PaymentSummary.model_validate(e) for e in result.scalars().all()],
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentEventResponse,
    summary="Get a single payment event by ID",
)
async def get_payment(
    payment_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(require_role("admin", "ops", "finance")),
):
    result = await db.execute(
        select(PaymentEvent).where(PaymentEvent.id == payment_id)
    )
    event = result.scalar_one_or_none()
    if not event:
        raise HTTPException(status_code=404, detail="Payment event not found.")
    return event


@router.get(
    "/loan/{loan_id}/account",
    response_model=LoanAccountResponse,
    summary="Get current loan account state",
)
async def get_loan_account(
    loan_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    result = await db.execute(
        select(LoanAccount).where(LoanAccount.loan_id == loan_id)
    )
    account = result.scalar_one_or_none()
    if not account:
        raise HTTPException(
            status_code=404,
            detail=f"Loan account '{loan_id}' not found.",
        )
    return account


@router.post(
    "/simulate",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Simulate a Kafka payment event (local testing only)",
    description=(
        "Injects a payment event directly into the processing pipeline. "
        "Use this to test the full flow locally without a real Kafka broker. "
        "Disabled in production environments."
    ),
)
async def simulate_payment(
    payload: SimulatePaymentRequest,
    current_user: dict = Depends(require_role("admin")),
):
    from config import settings
    if settings.ENVIRONMENT == "production":
        raise HTTPException(
            status_code=403,
            detail="Simulate endpoint is disabled in production.",
        )

    await consumer._process_message(
        payload=payload.model_dump(mode="json"),
        topic="simulated",
        partition=0,
        offset=1,
    )
    return {"message": "Payment event injected into processing pipeline."}

