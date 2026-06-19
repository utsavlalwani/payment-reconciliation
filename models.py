import uuid, enum, datetime
from decimal import Decimal
from typing import Optional

from sqlalchemy import String, Numeric, Integer, DateTime, Date, Text, Boolean, Enum as SAEnum, Index, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database import Base


# --- Enums -----------------------------------------------------

class PaymentStatus(str, enum.Enum):
    RECEIVED = "received"  # event consumed from Kafka
    APPLIED = "applied"  # payment applied to loan account
    DUPLICATE = "duplicate"  # duplicate event -- skipped
    FAILED = "failed"  # processing failed -- manual review


class PaymentMode(str, enum.Enum):
    NACH = "nach"  # National Automated Clearing House
    UPI = "upi"
    NEFT = "neft"
    RTGS = "rtgs"
    IMPS = "imps"
    CARD = "card"
    CASH = "cash"


class MismatchType(str, enum.Enum):
    MISSING_IN_SETTLEMENT = "missing_in_settlement"  # we processed it, gateway didn't settle
    MISSING_IN_OUR_RECORDS = "missing_in_our_records"  # settled but no event received
    AMOUNT_MISMATCH = "amount_mismatch"  # amounts don't match
    TIMING_MISMATCH = "timing_mismatch"  # date boundary issue


class ExceptionStatus(str, enum.Enum):
    OPEN = "open"
    IN_REVIEW = "in_review"
    RESOLVED = "resolved"
    WAIVED = "waived"


# --- Loan account (simplified -- owned by this service) ----------------------------

class LoanAccount(Base):
    """
    A simplified loan account record. Local read-model of the loan account, kept in sync by payment events.
    """
    __tablename__ = "loan_accounts"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    loan_id: Mapped[str] = mapped_column(String(50), nullable=False, unique=True, index=True)
    borrower_name: Mapped[str] = mapped_column(String(200), nullable=False)
    principal_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    outstanding_balance: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    emi_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    emi_due_date: Mapped[datetime.date] = mapped_column(Date, nullable=False)
    total_emis: Mapped[int] = mapped_column(Integer, nullable=False)
    emis_paid: Mapped[int] = mapped_column(Integer, default=0)
    is_npa: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=datetime.datetime.utcnow)
    updated_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=datetime.datetime.utcnow,
                                                          onupdate=datetime.datetime.utcnow)
    payment_events: Mapped[list["PaymentEvent"]] = relationship("PaymentEvent", back_populates="loan_account",
                                                                lazy="selectin")


# --- Payment event (immutable log of every Kafka message processed) -------------------------------

class PaymentEvent(Base):
    """
    Immutable record of every payment event consumed from Kafka.

    CRITICAL: transaction_id has a UNIQUE constraint -- this is the deduplication mechanism. INSERT the transaction_id before processing.
    If the INSERT raises UniqueConstraintViolation -> already processed -> skip.

    This table is append-only. Never update or delete rows.
    """
    __tablename__ = "payment_events"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )

    # The gateway's unique transaction ID -- our deduplication key
    transaction_id: Mapped[str] = mapped_column(
        String(100), nullable=False, unique=True, index=True
    )

    loan_id: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    payment_mode: Mapped[str] = mapped_column(SAEnum(PaymentMode), nullable=False)
    payment_date: Mapped[datetime.date] = mapped_column(Date, nullable=False)
    gateway_reference: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(SAEnum(PaymentStatus), default=PaymentStatus.RECEIVED, nullable=False)

    # Kafka metadata -- useful for debugging and replay
    kafka_topic: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    kafka_partition: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    kafka_offset: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    consumed_at: Mapped[Optional[datetime.datetime]] = mapped_column(DateTime(timezone=True), default=datetime.datetime.utcnow)
    processed_at: Mapped[Optional[datetime.datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    loan_account: Mapped[Optional["LoanAccount"]] = relationship(
        "LoanAccount",
        primaryjoin="PaymentEvent.loan_id == foreign(LoanAccount.loan_id)",
        back_populates="payment_events",
        lazy="selectin",
        viewonly=True,
    )

    __table_args__ = (Index("ix_payment_event_loan_date", "loan_id", "payment_date"),)


# --- Settlement file record (one per row in the daily settlement CSV) -------------

class SettlementRecord(Base):
    """
    One row per transaction in the gateway's daily settlement file. We compare these against payment_events to find mismatches.
    """
    __tablename__ = "settlement_records"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    settlement_date: Mapped[datetime.date] = mapped_column(Date, nullable=False, index=True)
    transaction_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    loan_id: Mapped[str] = mapped_column(String(50), nullable=False)
    settled_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    gateway_fee: Mapped[Decimal] = mapped_column(Numeric(10, 2), default=0)
    net_amount: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    is_reconciled: Mapped[bool] = mapped_column(Boolean, default=False)
    imported_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=datetime.datetime.utcnow)

    __table_args__ = (UniqueConstraint("settlement_date", "transaction_id", name="uq_settlement_txn"),)


# --- Reconciliation Exception ---------------------------------------

class ReconciliationException(Base):
    """
    Created when a mismatch is found between payment_events and settlement_records. Ops team reviews and resolves there within the SLA.
    """
    __tablename__ = "reconciliation_exceptions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    reconciliation_date: Mapped[datetime.date] = mapped_column(Date, nullable=False, index=True)
    transaction_id: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    loan_id: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    mismatch_type: Mapped[str] = mapped_column(SAEnum(MismatchType), nullable=False)
    our_amount: Mapped[Optional[Decimal]] = mapped_column(Numeric(12, 2), nullable=True)
    settlement_amount: Mapped[Optional[Decimal]] = mapped_column(Numeric(12, 2), nullable=True)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(SAEnum(ExceptionStatus), default=ExceptionStatus.OPEN, nullable=False, index=True)
    assigned_to: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)
    resolution_notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=datetime.datetime.utcnow)
    resolved_at: Mapped[Optional[datetime.datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (Index("ix_recon_exception_date_status", "reconciliation_date", "status"),)

