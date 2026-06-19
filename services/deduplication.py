"""
Deduplication service.

Every payment event from Kafka carries a gateway-assigned transaction_id. Payment gateways guarantee at-least-once delivery -- meaning the same event CAN arrive more than once (network retry, gateway restart, consumer restart).

If we apply the same payment twice, the customer gets double credit on their loan account -- a serious financial error.

Strategy: Try to Insert the transaction_id into payment_events with a UNIQUE constraint. PostgreSQL will raise UniqueViolation if it already exists.
    -> UniqueViolation -> duplicate, skip processing
    -> INSERT succeeds -> new event, proceed

This is the idempotency pattern -- safe to run the same event multiple times with the same end result.
"""

import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from models import PaymentEvent

logger = logging.getLogger(__name__)


class DeduplicationService:

    async def is_duplicate(self, db: AsyncSession, transaction_id: str) -> bool:
        """
        Returns True if this transaction_id has already been processed. Uses a SELECT for the fast-path check (avoids INSERT overhead on the fraction of events that are genuine duplicates).
        """
        result = await db.execute(
            select(PaymentEvent.id).where(
                PaymentEvent.transaction_id == transaction_id
            ).limit(1)
        )
        exists = result.scalar_one_or_none()
        if exists:
            logger.info(f"Duplicate detected: transaction_id={transaction_id}")
        return exists is not None

    async def safe_insert(self, db: AsyncSession, event: PaymentEvent) -> bool:
        """
        Attempts to insert the event row. Returns True if inserted (new event), False if duplicate (constraint violation).

        This is the atomic safety net -- even if two consumers somehow race on the same transaction_id, only one INSERT will succeed.
        """
        try:
            db.add(event)
            await db.flush()
            return True
        except IntegrityError:
            await db.rollback()
            logger.warning(
                f"IntegrityError on insert -- duplicate event: "
                f"transaction_id={event.transaction_id}"
            )
            return False

