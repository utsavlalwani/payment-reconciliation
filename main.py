import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from config import settings
from database import create_tables
from middleware.tracing import RequestTracingMiddleware
from services.consumer import consumer
from routers import payments, reconciliation, exceptions, health, auth

logging.basicConfig(
    level=logging.DEBUG if settings.DEBUG else logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(
        f"Starting {settings.APP_NAME} v{settings.APP_VERSION} "
        f"[{settings.ENVIRONMENT}]"
    )
    await create_tables()

    # Start Kafka consumer in background thread
    consumer.start()
    logger.info("Kafka consumer started.")

    yield

    # Graceful shutdown
    consumer.stop()
    logger.info("Kafka consumer stopped. Shutting down.")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="""
**Payment Reconciliation Service** processes payment events from Kafka,
applies them to loan accounts with idempotent deduplication, and reconciles daily settlement files from the payment gateway.

## Core flows

### Real-time payment processing
1. Payment gateway publishes event to Kafka `payment_events` topic
2. Consumer reads event, checks for duplicates via `transaction_id` unique constraint
3. If new: applies payment to loan account, updates EMI status, publishes SQS event
4. Commits Kafka offset only after successful DB write

### Daily reconciliation
1. Finance team uploads settlement CSV via `POST /api/v1/reconciliation/run`
2. Engine compares settlement rows vs our `payment_events` table
3. Mismatches classified into 3 categories and written to exception queue
4. Ops team resolves exceptions within 24hr SLA

## Roles
- `ops` -- view payments, manage exceptions
- `finance` -- trigger reconciliation, view reports
- `admin` -- full access including simulate endpoint
    """,
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(RequestTracingMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(Exception)
async def unhandled(request: Request, exc: Exception):
    request_id = getattr(request.state, "request_id", "unknown")
    logger.error(f"Unhandled [{request_id}]: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={
            "error": "internal_server_error",
            "message": "An unexpected error occurred.",
            "request_id": request_id,
        },
    )


# Prometheus metrics endpoint -- scraped by Grafana
@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.include_router(health.router, prefix="/health", tags=["Health"])
app.include_router(auth.router, prefix="/api/v1/auth", tags=["Auth"])
app.include_router(payments.router, prefix="/api/v1/payments", tags=["Payments"])
app.include_router(reconciliation.router, prefix="/api/v1/reconciliation", tags=["Reconciliation"])
app.include_router(exceptions.router, prefix="/api/v1/exceptions", tags=["Exceptions"])

if __name__ == '__main__':
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8002, reload=True)

