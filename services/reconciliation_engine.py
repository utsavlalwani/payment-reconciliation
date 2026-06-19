"""
Reconciliation engine.

Runs daily -- compares every transaction in the gateway's settlement file against our payment_events table. Raises exceptions for any mismatch.

3 mismatch categories:
    1. MISSING_IN_SETTLEMENT:
        We have the event in our records but the gateway didn't include it in their settlement. Could mean -- timing boundary (late arrival), gateway error, or we processed a fraudulent/test event.

    2. MISSING_IN_OUR_RECORDS:
        Gateway settled it, but we have no event. Most critical -- means we missed revenue -> Investigate Kafka consumer gaps immediately.

    3. AMOUNT_MISMATCH:
        Both sides recorded the transaction but amounts differ. Often caused by gateway fees being deducted differently than expected. We tolerate AMOUNT_TOLERANCE_PAISE to absorb rounding differences.
"""

import logging, datetime
from decimal import Decimal
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from models import PaymentEvent, SettlementRecord, ReconciliationException, MismatchType, ExceptionStatus, PaymentStatus
from schemas.reconciliation import SettlementRow, ReconciliationResult
from config import settings

logger = logging.getLogger(__name__)


class ReconciliationEngine:

    async def run(self, db: AsyncSession, settlement_date: datetime.date, settlement_rows: list[SettlementRow]) -> ReconciliationResult:
        """
        Main reconciliation entry point. Called once per day after the settlement file is received.
        """
        logger.info(
            f"Reconciliation started: date={settlement_date} "
            f"rows={len(settlement_rows)}"
        )

        matched = 0
        exceptions_raised = 0
        missing_in_settlement = 0
        missing_in_our_records = 0
        amount_mismatches = 0

        # Building a lookup dict of settlement records: transaction_id -> row
        settlement_map: dict[str, SettlementRow] = {row.transaction_id: row for row in settlement_rows}

        # Fetching all our events for this date
        our_events_result = await db.execute(
            select(PaymentEvent).where(
                PaymentEvent.payment_date == settlement_date,
                PaymentEvent.status == PaymentStatus.APPLIED,
            )
        )
        our_events: list[PaymentEvent] = our_events_result.scalars().all()
        our_event_map = {e.transaction_id: e for e in our_events}

        tolerance = Decimal(settings.AMOUNT_TOLERANCE_PAISE) / 100  # converting paise to rupees

        # --- Check 1: our events vs settlement ----------------------------
        for txn_id, event in our_event_map.items():
            if txn_id not in settlement_map:
                # We processed it -- gateway didn't settle it
                exc = ReconciliationException(
                    reconciliation_date=settlement_date,
                    transaction_id=txn_id,
                    loan_id=event.loan_id,
                    mismatch_type=MismatchType.MISSING_IN_SETTLEMENT,
                    our_amount=event.amount,
                    settlement_amount=None,
                    description=(
                        f"Payment event {txn_id} processed in our system "
                        f"(Rs.{event.amount}) but not found in settlement file "
                        f"for {settlement_date}. Possible late settlement or gateway error."
                    ),
                )
                db.add(exc)
                missing_in_settlement += 1
                exceptions_raised += 1
                logger.warning(f"MISSING_IN_SETTLEMENT: txn={txn_id} amount=Rs.{event.amount}")
            else:
                # Transaction exists in both -- check amount
                settlement_row = settlement_map[txn_id]
                amount_diff = abs(event.amount - settlement_row.settled_amount)

                if amount_diff > tolerance:
                    exc = ReconciliationException(
                        reconciliation_date=settlement_date,
                        transaction_id=txn_id,
                        loan_id=event.loan_id,
                        mismatch_type=MismatchType.AMOUNT_MISMATCH,
                        our_amount=event.amount,
                        settlement_amount=settlement_row.settled_amount,
                        description=(
                            f"Amount mismatch for {txn_id}: "
                            f"our records show Rs.{event.amount}, "
                            f"settlement shows Rs.{settlement_row.settled_amount} "
                            f"(diff=Rs.{amount_diff}, tolerance=Rs.{tolerance})."
                        ),
                    )
                    db.add(exc)
                    amount_mismatches += 1
                    exceptions_raised += 1
                    logger.warning(
                        f"AMOUNT_MISMATCH: txn={txn_id} "
                        f"ours=Rs.{event.amount} settled=Rs.{settlement_row.settled_amount}"
                    )
                else:
                    # All good -- mark settlement record as reconciled
                    await db.execute(
                        update(SettlementRecord)
                        .where(
                            SettlementRecord.transaction_id == txn_id,
                            SettlementRecord.settlement_date == settlement_date,
                        )
                        .values(is_reconciled=True)
                    )
                    matched += 1
        for txn_id, row in settlement_map.items():
            if txn_id not in our_event_map:
                exc = ReconciliationException(
                    reconciliation_date=settlement_date,
                    transaction_id=txn_id,
                    loan_id=row.loan_id,
                    mismatch_type=MismatchType.MISSING_IN_OUR_RECORDS,
                    our_amount=None,
                    settlement_amount=row.settled_amount,
                    description=(
                        f"Settlement file includes {txn_id} (Rs.{row.settled_amount}) "
                        f"but no matching event found in our records. "
                        f"Kafka consumer may have missed this event --> investigate immediately."
                    ),
                )
                db.add(exc)
                missing_in_our_records += 1
                exceptions_raised += 1
                logger.error(
                    f"MISSIG_IN_OUR_RECORDS: txn={txn_id} "
                    f"settled=Rs.{row.settled_amount} loan={row.loan_id}"
                )

        await db.flush()

        result = ReconciliationResult(
            settlement_date=settlement_date,
            total_settlement_rows=len(settlement_rows),
            matched=matched,
            exceptions_raised=exceptions_raised,
            missing_in_settlement=missing_in_settlement,
            missing_in_our_records=missing_in_our_records,
            amount_mismatches=amount_mismatches,
        )

        # Updating Prometheus gauge for open exceptions
        from services.metrics import open_exceptions
        open_exceptions.set(exceptions_raised)

        logger.info(
            f"Reconciliation complete: date={settlement_date} "
            f"matched={matched} exceptions={exceptions_raised}"
        )
        return result
