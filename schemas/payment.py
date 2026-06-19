import datetime
from decimal import Decimal
from typing import Optional, List
from uuid import UUID
from pydantic import BaseModel, Field
from models import PaymentStatus, PaymentMode


class PaymentEventResponse(BaseModel):
    id: UUID
    transaction_id: str
    loan_id: str
    amount: Decimal
    payment_mode: PaymentMode
    payment_date: datetime.date
    gateway_reference: Optional[str]
    status: PaymentStatus
    kafka_partition: Optional[int]
    kafka_offset: Optional[int]
    consumed_at: datetime.datetime
    processed_at: Optional[datetime.datetime]

    model_config = {"from_attributes": True}


class LoanAccountResponse(BaseModel):
    id: UUID
    loan_id: str
    borrower_name: str
    principal_amount: Decimal
    outstanding_balance: Decimal
    emi_amount: Decimal
    emi_due_date: datetime.date
    total_emis: int
    emis_paid: int
    is_npa: bool
    updated_at: datetime.datetime

    model_config = {"from_attributes": True}


class PaymentSummary(BaseModel):
    loan_id: str
    transaction_id: str
    amount: Decimal
    payment_mode: PaymentMode
    payment_date: datetime.date
    status: PaymentStatus
    consumed_at: datetime.datetime

    model_config = {"from_attributes": True}


class PaginatedPayments(BaseModel):
    total: int
    page: int
    page_size: int
    items: List[PaymentSummary]


# Simulate a payment event (used by mock Kafka endpoint for testing)
class SimulatePaymentRequest(BaseModel):
    transaction_id: str = Field(..., min_length=5, max_length=100)
    loan_id: str = Field(..., min_length=3, max_length=50)
    amount: Decimal = Field(..., ge=1)
    payment_mode: PaymentMode
    payment_date: datetime.date
    gateway_reference: Optional[str] = None

    model_config = {
        "json_schema_extra": {
            "example": {
                "transaction_id": "GW-TXN-20241201-001234",
                "loan_id": "LOAN-2024-000123",
                "amount": 5000.00,
                "payment_mode": "upi",
                "payment_date": "2024-12-01",
                "gateway_reference": "UPI-REF-987654",
            }
        }
    }

