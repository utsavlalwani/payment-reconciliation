from pydantic_settings import BaseSettings, SettingsConfigDict
from functools import lru_cache


class Settings(BaseSettings):
    # App
    APP_NAME: str = "Payment Reconcilation Service"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False
    ENVIRONMENT: str = "development"

    # Security
    SECRET_KEY: str = "change-me-in-production"
    ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 60

    # Database
    DATABASE_URL: str = "postgresql+asyncpg://postgres:password@localhost:5432/payment_recon"
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC_PAYMENT_EVENTS: str = "payment_events"
    KAFKA_CONSUMER_GROUP: str = "payment-recon-group"
    KAFKA_AUTO_OFFSET_RESET: str = "earliest"

    # AWS
    AWS_REGION: str = "ap-south-1"
    AWS_ACCESS_KEY_ID: str = ""
    AWS_SECRET_ACCESS_KEY: str = ""
    SQS_QUEUE_URL: str = ""
    S3_BUCKET_NAME: str = "loanflow-settlement-files"

    # Feature flags
    USE_REAL_KAFKA: bool = False
    USE_AWS_SQS: bool = False
    USE_AWS_S3: bool = False

    # Reconcilation
    EXCEPTION_RESOLUTION_SLA_HOURS: int = 24
    # Gateway fees sometimes cause small deductions -- we tolerate up to 100 paise
    AMOUNT_TOLERANCE_PAISE: int = 100

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        case_sensitive=False,
    )


@lru_cache()
def get_settings() -> Settings:
    return Settings()


settings = get_settings()