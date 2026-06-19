import datetime
from decimal import Decimal
from typing import Optional, List
from uuid import UUID
from pydantic import BaseModel, Field
from models import MismatchType, ExceptionStatus


class SettlementRow(BaseModel):
    """One row parsed from the gateway's settlement CSV."""
    transaction_id: str
    loan_id: str
    settled_amount: Decimal
    gateway_fee: Decimal = Decimal("0")
    net_amount: Decimal


class SettlementFileUpload(BaseModel):
    settlement_date: datetime.date
    rows: List[SettlementRow]


class ReconciliationResult(BaseModel):
    settlement_date: datetime.date
    total_settlement_rows: int
    matched: int
    exceptions_raised: int
    missing_in_settlement: int
    missing_in_our_records: int
    amount_mismatches: int


class ExceptionResponse(BaseModel):
    id: UUID
    reconciliation_date: datetime.date
    transaction_id: Optional[str]
    loan_id: Optional[str]
    mismatch_type: MismatchType
    our_amount: Optional[Decimal]
    settlement_amount: Optional[Decimal]
    description: str
    status: ExceptionStatus
    assigned_to: Optional[str]
    resolution_notes: Optional[str]
    created_at: datetime.datetime
    resolved_at: Optional[datetime.datetime]

    model_config = {"from_attributes": True}


class ExceptionResolve(BaseModel):
    status: ExceptionStatus
    resolution_notes: str = Field(..., min_length=10, max_length=2000)
    assigned_to: Optional[str] = None

