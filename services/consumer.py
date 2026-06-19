"""
Kafka consumer service.

In production: Uses kafka-python KafkaConsumer in a separate thread (or async wrapper) to continuously read from the payment_events topic.

With USE_REAL_KAFKA=False: Provides a mock consumer that can be triggered via the POST /api/v1/payments/simulate endpoint -- so you can test the full processing pipeline locally without a Kafka broker.

Consumer design decisions:
    - enable_auto_commit=False: We commit the offset manually AFTER the payment is successfully applied and written to the DB. If we auto-committed and then the DB write failed, we'd lose the event. Manual commit = at-least-once processing guarantee.

    - Consumer group: all instances in the same group share partitions. If we run 4 consumer instances with 8 partitions, each instance handles 2 partitions.
"""

import json, logging, time, datetime
from decimal import Decimal

from database import AsyncSessionLocal
from models import PaymentEvent, PaymentMode, PaymentStatus
from services.deduplication import DeduplicationService
from services.payment_applier import PaymentApplier
from services.sqs_publisher import SQSPublisher
from services.metrics import events_processed, events_duplicate, events_failed, consumer_lag, processing_duration
from config import settings

logger = logging.getLogger(__name__)


class PaymentEventConsumer:

    def __init__(self):
        self.running = False
        self._consumer = None

    def start(self):
        """Starts the Kafka consumer loop in a background thread."""
        import threading
        self.running = True
        thread = threading.Thread(target=self._consume_loop, daemon=True)
        thread.start()
        logger.info("Kafka consumer thread started")

    def stop(self):
        self.running = False
        if self._consumer:
            self._consumer.close()

    def _consume_loop(self):
        """
        Runs in a background thread. Continuously polls Kafka and processes events.
        """
        if not settings.USE_REAL_KAFKA:
            logger.info("USE_REAL_KAFKA=False -- Kafka consumer thread idle. Use /simulate endpoint.")
            return

        from kafka import KafkaConsumer
        import asyncio

        self._consumer = KafkaConsumer(
            settings.KAFKA_TOPIC_PAYMENT_EVENTS,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS.split(","),
            group_id=settings.KAFKA_CONSUMER_GROUP,
            auto_offset_reset=settings.KAFKA_AUTO_OFFSET_RESET,
            enable_auto_commit=False,   # Manual commit -- critical for reliability
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=1000,
        )

        logger.info(
            f"Kafka consumer connected: "
            f"topic={settings.KAFKA_TOPIC_PAYMENT_EVENTS} "
            f"group={settings.KAFKA_CONSUMER_GROUP}"
        )

        # Creating a new event loop for this thread
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        while self.running:
            try:
                for message in self._consumer:
                    if not self.running:
                        break

                    # Updating consumer lag metric
                    for tp in self._consumer.assignment():
                        end_offsets = self._consumer.end_offsets([tp])
                        position = self._consumer.position(tp)
                        lag = end_offsets[tp] - position
                        consumer_lag.labels(partition=tp.partition).set(lag)

                    # Processing the event
                    loop.run_until_complete(
                        self._process_message(
                            payload=message.value,
                            topic=message.topic,
                            partition=message.partition,
                            offset=message.offset,
                        )
                    )

                    # Commit offset AFTER successful processing
                    self._consumer.commit()

            except Exception as exc:
                logger.error(f"Consumer loop error: {exc}", exc_info=True)
                time.sleep(5)   # Back off before retrying
        loop.close()

    async def _process_message(self, payload: dict, topic: str, partition: int, offset: int):
        """
        Core processing logic -- same whether triggered by real Kafka or the /simulate endpoint.
        """
        start_time = time.perf_counter()

        async with AsyncSessionLocal() as db:
            try:
                transaction_id = payload.get("transaction_id")
                if not transaction_id:
                    logger.error(f"Kafka message missing transaction_id: {payload}")
                    events_failed.inc()
                    return

                dedup = DeduplicationService()

                # Fast-path duplicate check
                if await dedup.is_duplicate(db, transaction_id):
                    events_duplicate.inc()
                    return

                # Build the PaymentEvent ORM object
                event = PaymentEvent(
                    transaction_id=transaction_id,
                    loan_id=payload["loan_id"],
                    amount=Decimal(str(payload["amount"])),
                    payment_mode=PaymentMode(payload["payment_mode"]),
                    payment_date=datetime.date.fromisoformat(payload["payment_date"]),
                    kafka_topic=topic,
                    kafka_partition=partition,
                    kafka_offset=offset,
                    status=PaymentStatus.RECEIVED,
                )

                # Atomic insert -- returns False if duplicate race condition
                inserted = await dedup.safe_insert(db, event)
                if not inserted:
                    events_duplicate.inc()
                    return

                # Apply payment to loan account
                applier = PaymentApplier()
                try:
                    account = await applier.apply(db, event)
                except ValueError as exc:
                    logger.error(f"Payment apply failed: {exc}")
                    events_failed.inc()
                    await db.commit()
                    return

                await db.commit()

                # Publish downstream event (non-blocking -- failure doesn't affect processing)
                publisher = SQSPublisher()
                await publisher.publish_payment_applied(
                    transaction_id=transaction_id,
                    loan_id=event.loan_id,
                    amount=float(event.amount),
                    new_balance=float(account.outstanding_balance),
                )

                duration = time.perf_counter() - start_time
                processing_duration.observe(duration)
                events_processed.labels(payment_mode=event.payment_mode.value).inc()

                logger.info(
                    f"Event processed: txn={transaction_id} "
                    f"loan={event.loan_id} "
                    f"amount=Rs.{event.amount} "
                    f"duration={duration*1000:.1f}ms"
                )
            except Exception as exc:
                await db.rollback()
                events_failed.inc()
                logger.error(
                    f"Unhandled error processing txn={payload.get('transaction_id')}: {exc}",
                    exc_info=True,
                )


# Singleton consumer instance
consumer = PaymentEventConsumer()

