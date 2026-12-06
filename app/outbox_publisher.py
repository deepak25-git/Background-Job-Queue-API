import logging
import time
from datetime import datetime, timezone
from typing import Any

from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.config import get_settings
from app.database import SessionLocal
from app.models import OutboxEvent
from app.redis_client import get_redis_client, publish_job_id

logger = logging.getLogger(__name__)


def publish_pending_batch(
    db: Session,
    redis_client: Any,
    *,
    stream_key: str,
    batch_size: int = 50,
) -> tuple[int, int]:
    """Publish pending outbox entries to Redis Streams.

    Returns (published_count, failed_count). Entries stay pending (published_at=None)
    if Redis fails so subsequent polls retry them.
    """
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.id.asc())
        .limit(batch_size)
    )
    if db.bind is not None and db.bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    pending_entries = list(db.scalars(stmt).all())
    if not pending_entries:
        return 0, 0

    published = 0
    failed = 0

    for entry in pending_entries:
        entry.publish_attempts += 1
        try:
            stream_id = publish_job_id(redis_client, stream_key, entry.job_id)
        except RedisError as exc:
            entry.last_error = str(exc)
            failed += 1
            logger.warning(
                "Failed to publish outbox %s (job %s) to Redis (attempt %s): %s",
                entry.id,
                entry.job_id,
                entry.publish_attempts,
                exc,
            )
            continue

        entry.published_at = datetime.now(timezone.utc)
        entry.last_error = None
        published += 1
        logger.info(
            "Published outbox %s (job %s) to stream '%s' as %s.",
            entry.id,
            entry.job_id,
            stream_key,
            stream_id,
        )

    db.commit()
    return published, failed


def run_publisher_once(
    redis_client: Any,
    session_factory: sessionmaker[Session],
    *,
    stream_key: str,
    batch_size: int = 50,
) -> tuple[int, int]:
    """Run one outbox poll-and-publish cycle inside a fresh DB session."""
    with session_factory() as db:
        return publish_pending_batch(
            db,
            redis_client,
            stream_key=stream_key,
            batch_size=batch_size,
        )


def run_outbox_publisher() -> None:
    """Continuously relay pending outbox entries from PostgreSQL to Redis Streams."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    settings = get_settings()
    redis_client = get_redis_client()
    poll_sleep_seconds = max(settings.outbox_poll_interval_ms / 1000.0, 0.05)

    logger.info(
        "Outbox publisher started (stream='%s', poll_ms=%s, batch=%s).",
        settings.redis_stream_key,
        settings.outbox_poll_interval_ms,
        settings.outbox_batch_size,
    )

    try:
        while True:
            try:
                published, failed = run_publisher_once(
                    redis_client,
                    SessionLocal,
                    stream_key=settings.redis_stream_key,
                    batch_size=settings.outbox_batch_size,
                )
            except Exception:
                logger.exception("Unexpected error in outbox publisher loop.")
                time.sleep(poll_sleep_seconds)
                continue

            # If a full batch succeeded with no failures, drain immediately; otherwise wait.
            if published < settings.outbox_batch_size or failed > 0:
                time.sleep(poll_sleep_seconds)
    except KeyboardInterrupt:
        logger.info("Outbox publisher shutting down.")


if __name__ == "__main__":
    run_outbox_publisher()
