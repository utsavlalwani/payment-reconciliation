"""
SQS publisher for downstream event notification.

After a payment is applied, we publish an event to SQS. Downstream consumers (notification service, analytics, NPA monitoring) independently subscribe and react without tight coupling to this service.

If SQS publish fails -- we log the error but NEVER let it affect the main payment processing flow. SQS failure is a non-critical side effect.
"""

import json, logging, datetime
from config import settings

logger = logging.getLogger(__name__)


class SQSPublisher:

    async def publish_payment_applied(self, transaction_id: str, loan_id: str, amount: float, new_balance: float):
        event = {
            "event_type": "payment_applied",
            "transaction_id": transaction_id,
            "loan_id": loan_id,
            "amount": amount,
            "new_balance": new_balance,
            "timestamp": datetime.datetime.utcnow().isoformat(),
        }

        if not settings.USE_AWS_SQS:
            logger.info(f"[SQS MOCK] payment_applied: {event}")
            return

        try:
            import boto3
            sqs = boto3.client(
                "sqs",
                region_name=settings.AWS_REGION,
                aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
                aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
            )
            sqs.send_message(
                QueueUrl=settings.SQS_QUEUE_URL,
                MessageBody=json.dumps(event),
                MessageAttributes={
                    "event_type": {
                        "DataType": "String",
                        "StringValue": "payment_applied",
                    }
                },
            )
            logger.info(f"SQS event published: txn={transaction_id}")
        except Exception as exc:
            logger.error(f"SQS publish failed for txn={transaction_id}: {exc}")

