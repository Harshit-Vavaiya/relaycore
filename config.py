import os
from pydantic import BaseModel

class Settings(BaseModel):
    # App Information
    APP_NAME: str = "RelayCore"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = os.getenv("DEBUG", "false").lower() in ("true", "1", "yes")

    # Networking & Servers
    HOST: str = os.getenv("HOST", "127.0.0.1")
    PORT: int = int(os.getenv("PORT", "8000"))
    RECEIVER_PORT: int = int(os.getenv("RECEIVER_PORT", "9000"))

    # Database & Broker
    BROKER_TYPE: str = os.getenv("BROKER_TYPE", "sqlite").lower()  # "sqlite" or "redis"
    SQLITE_PATH: str = os.getenv("SQLITE_PATH", "relaycore.db")
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    # Retry & Queue Policies
    DEFAULT_MAX_RETRIES: int = int(os.getenv("MAX_RETRIES", "5"))
    BASE_BACKOFF_SECONDS: float = float(os.getenv("BASE_BACKOFF", "1.0"))
    MAX_BACKOFF_SECONDS: float = float(os.getenv("MAX_BACKOFF", "60.0"))
    VISIBILITY_TIMEOUT_SECONDS: float = float(os.getenv("VISIBILITY_TIMEOUT", "15.0"))
    WORKER_CONCURRENCY: int = int(os.getenv("WORKER_CONCURRENCY", "4"))
    DISPATCH_TIMEOUT_SECONDS: float = float(os.getenv("DISPATCH_TIMEOUT", "4.0"))

    # Cryptography & Security
    HMAC_SECRET: str = os.getenv("HMAC_SECRET", "relaycore-enterprise-secret-key-2026")
    TIMESTAMP_TOLERANCE_SECONDS: int = int(os.getenv("TIMESTAMP_TOLERANCE", "300"))

settings = Settings()
