from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables or a .env file."""

    app_name: str = "Background Job Queue API"
    debug: bool = False
    database_url: str = "postgresql+psycopg://postgres:postgres@localhost:5432/job_queue"

    # Redis Streams configuration
    redis_url: str = "redis://localhost:6379/0"
    redis_stream_key: str = "jobs:stream"
    redis_consumer_group: str = "jobs:workers"
    redis_consumer_name: str = "worker-1"
    worker_block_ms: int = 2000

    # Outbox, recovery, and bounded retries
    outbox_poll_interval_ms: int = 500
    outbox_batch_size: int = 50
    claim_stale_ms: int = 5000
    max_attempts: int = 3

    # Optional local demo knobs (disabled by default)
    worker_processing_delay_seconds: float = 0.0
    worker_force_error_category: str = ""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    """Return cached settings so .env is read once per process."""
    return Settings()
