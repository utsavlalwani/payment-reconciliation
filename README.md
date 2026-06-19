# Payment Reconciliation Service

A standalone payment-reconciliation microservice for a digital-lending platform. It runs
independently of the other platform services and is configured to coexist with them on
distinct ports and databases:

| Service            | API port | Postgres port |
| ------------------ | -------- | ------------- |
| Loan Origination   | 8000     | 5432          |
| KYC                | 8001     | 5433          |
| **This service**   | **8002** | **5434**      |

## What it does

- **Consumes payment events** from a Kafka `payment_events` topic. When `USE_REAL_KAFKA`
  is off, the consumer thread stays idle and events are injected via the `/simulate`
  endpoint instead — no broker required.
- **Applies payments to local loan accounts** with idempotent deduplication. Each event
  carries a gateway `transaction_id`; a UNIQUE constraint on that column makes reprocessing
  the same event safe (the duplicate insert is caught and skipped), so a payment is never
  applied twice.
- **Publishes a downstream SQS event** (`payment_applied`) after each applied payment. When
  `USE_AWS_SQS` is off this is mocked to a log line, and an SQS failure never aborts payment
  processing.
- **Reconciles daily settlement CSVs.** Finance uploads the gateway's settlement file; the
  engine diffs it against our processed events and raises typed
  `ReconciliationException` rows for each mismatch (`missing_in_settlement`,
  `missing_in_our_records`, `amount_mismatch`), which Ops resolves within a 24-hour SLA.
- **Exposes Prometheus metrics** at `/metrics`.

## Feature flags

All three default to `False`, so the service runs fully locally with no external
infrastructure:

| Flag             | Off (default)                                  | On                          |
| ---------------- | ---------------------------------------------- | --------------------------- |
| `USE_REAL_KAFKA` | Consumer idle; use `/simulate` to inject events | Connects to a Kafka broker  |
| `USE_AWS_SQS`    | SQS publishes mocked to logs                   | Sends to a real SQS queue   |
| `USE_AWS_S3`     | No S3 access                                   | Uses S3                     |

## Endpoints

Interactive docs are served at `/docs` (Swagger) and `/redoc`.

### Health
- `GET /health/` — service status
- `GET /health/db` — database connectivity check

### Auth
- `POST /api/v1/auth/login` — exchange credentials for a JWT bearer token

### Payments
- `GET /api/v1/payments/` — list payment events (paginated; filter by `loan_id`, `status`)
- `GET /api/v1/payments/{payment_id}` — get a single payment event
- `GET /api/v1/payments/loan/{loan_id}/account` — current loan account state
- `POST /api/v1/payments/simulate` — inject a payment event into the processing pipeline
  (local testing; disabled when `ENVIRONMENT=production`)

### Reconciliation
- `POST /api/v1/reconciliation/run` — upload a settlement CSV for a date and run reconciliation

### Exceptions
- `GET /api/v1/exceptions/` — list reconciliation exceptions (paginated; filter by `status`, `reconciliation_date`)
- `GET /api/v1/exceptions/{exception_id}` — get a single exception
- `PATCH /api/v1/exceptions/{exception_id}/resolve` — resolve or waive an exception
- `GET /api/v1/exceptions/summary/sla` — count of open exceptions past the 24h SLA

### Metrics
- `GET /metrics` — Prometheus exposition format

## Running locally

```bash
cp .env.example .env        # adjust as needed
docker-compose up           # API (8002), Postgres (5434), Kafka, Prometheus (9090)
```

Or run the API directly against a local Postgres:

```bash
pip install -r requirements.txt
uvicorn main:app --reload --port 8002
```

## Tests

```bash
pytest
```

Tests require a reachable PostgreSQL instance (the test database URL is configured in
`tests/conftest.py`).
