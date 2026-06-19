"""
Payment applier service.

Applies a validated, deduplicated payment event to the loan account:
    1. Reduce  outstanding balance
    2. Mark EMI as paid
    3. Advance the next EMI due date
    4. Check if loan is fully repaid
    5. Update payment event status to APPLIED
"""

import logging, datetime
from decimal import Decimal
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from models import LoanAccount, PaymentEvent, PaymentStatus

logger = logging.getLogger(__name__)


class PaymentApplier:

    async def apply(self, db: AsyncSession, event: PaymentEvent) -> LoanAccount:
        """
        Applies the payment to the loan account in a single DB transaction. Raises ValueError if the loan account is not found.
        """
        # Fetching the loan account
        result = await db.execute(
            select(LoanAccount).where(LoanAccount.loan_id == event.loan_id)
        )
        account = result.scalar_one_or_none()

        if not account:
            # Loan not found in our records -- flagging the event for manual review
            event.status = PaymentStatus.FAILED
            logger.error(
                f"Loan account not found for payment event: "
                f"loan_id={event.loan_id} transaction_id={event.transaction_id}"
            )
            raise ValueError(f"Loan account '{event.loan_id}' not found.")

        # Reducing the outstanding balance
        new_balance = max(
            account.outstanding_balance - event.amount,
            Decimal("0")
        )
        account.outstanding_balance = new_balance

        # Incrementing the EMIs paid counter
        account.emis_paid = min(account.emis_paid + 1, account.total_emis)

        # Advancing the next EMI due date by one month
        current_due = account.emi_due_date
        next_month = current_due.month % 12 + 1
        next_year = current_due.year + (1 if current_due.month == 12 else 0)
        try:
            account.emi_due_date = current_due.replace(year=next_year, month=next_month)
        except ValueError:
            # Handling month-end edge cases (e.g. Jan 31 -> Feb 28)
            import calendar
            last_day = calendar.monthrange(next_year, next_month)[1]
            account.emi_due_date = current_due.replace(year=next_year, month=next_month, day=last_day)

        # Marking loan as fully repaid if balance is zero
        if new_balance == Decimal("0"):
            logger.info(
                f"Loan {event.loan_id} fully repaid. "
                f"Total EMIs: {account.total_emis}"
            )

        # Marking the event as applied
        event.status = PaymentStatus.APPLIED
        event.processed_at = datetime.datetime.utcnow()

        logger.info(
            f"Payment applied: loan={event.loan_id} "
            f"amount=Rs.{event.amount} "
            f"new_balance=Rs.{new_balance} "
            f"emis_paid={account.emis_paid}/{account.total_emis}"
        )

        return account
    