"""
Prometheus metrics for the payment reconciliation service.

Tracks:
    - consumer_lag_total: How far behind the Kafka consumer is
    - events_processed_total: Running count of events processed
    - events_duplicate_total: Running count of duplicate events caught
    - processing_duration_seconds: Histogram of event processing time
    - open_exceptions_total: Current count of unresolved exceptions

Consumer lag is the most important metric -- if lag grows, it means either the gateway is flooding us or our processing is slow.
"""

from prometheus_client import Counter, Gauge, Histogram
events_processed = Counter(
    "payment_events_processed_total",
    "Total payment events successfully processed",
    ["payment_mode"],
)

events_duplicate = Counter(
    "payment_events_duplicate_total",
    "Total duplicate payment events detected and skipped",
)

events_failed = Counter(
    "payment_events_failed_total",
    "Total payment events that failed processing",
)

consumer_lag = Gauge(
    "kafka_consumer_lag_total",
    "Current Kafka consumer lag (messages behind the latest offset)",
    ["partition"],
)

processing_duration = Histogram(
    "payment_event_processing_duration_seconds",
    "Time taken to process a single payment event end-to-end",
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0],
)

open_exceptions = Gauge(
    "reconciliation_open_exceptions_total",
    "Current number of unresolved reconciliation exceptions",
)

reconciliation_run_duration = Histogram(
    "reconciliation_run_duration_seconds",
    "Time taken for a full reconciliation run",
)
