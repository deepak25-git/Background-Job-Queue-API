import logging
import time
import uuid
from typing import Any

from redis.exceptions import RedisError
from sqlalchemy.orm import Session, sessionmaker

from app.config import get_settings
from app.database import SessionLocal
from app.redis_client import ensure_consumer_group, get_redis_client
from app.services import (
    RecoverableProcessingError,
    calculate_sales_summary,
    claim_job_for_processing,
    complete_job_attempt,
    fail_job_attempt,
)

logger = logging.getLogger(__name__)


def process_job_message(
    db: Session,
    redis_client: Any,
    *,
    stream_key: str,
    group_name: str,
    consumer_name: str,
    message_id: str,
    fields: dict[str, str],
    stale_ms: int = 5000,
    max_attempts: int = 3,
    processing_delay_seconds: float = 0.0,
    force_error_category: str = "",
) -> str:
    """Process a Redis Stream message with atomic claim, fencing, bounded retries, and safe XACK."""
    raw_job_id = fields.get("job_id")
    try:
        job_id = uuid.UUID(str(raw_job_id))
    except (TypeError, ValueError):
        logger.error("Invalid job_id %r in stream message %s; acknowledging.", raw_job_id, message_id)
        redis_client.xack(stream_key, group_name, message_id)
        return "invalid_message"

    claim_outcome, job, claim_token = claim_job_for_processing(
        db,
        job_id=job_id,
        worker_name=consumer_name,
        stale_ms=stale_ms,
        max_attempts=max_attempts,
    )

    if claim_outcome == "not_found":
        logger.warning("Job %s not found in PostgreSQL; acknowledging %s.", job_id, message_id)
        redis_client.xack(stream_key, group_name, message_id)
        return "not_found"

    if claim_outcome in ("terminal", "exhausted"):
        logger.info(
            "Job %s is already terminal (%s); acknowledging %s without recalculating.",
            job_id,
            job.status.value if job else claim_outcome,
            message_id,
        )
        redis_client.xack(stream_key, group_name, message_id)
        return "already_terminal"

    if claim_outcome != "claimed" or job is None or claim_token is None:
        logger.info(
            "Job %s is currently active elsewhere (%s); leaving %s unacked.",
            job_id,
            claim_outcome,
            message_id,
        )
        return claim_outcome

    attempt_number = job.attempts
    logger.info(
        "Claimed job %s (attempt %s/%s, worker=%s, message=%s).",
        job_id,
        attempt_number,
        max_attempts,
        consumer_name,
        message_id,
    )

    if processing_delay_seconds > 0:
        time.sleep(processing_delay_seconds)

    try:
        summary = calculate_sales_summary(
            job.rows,
            force_error_category=force_error_category,
        )
    except RecoverableProcessingError as exc:
        logger.warning("Recoverable error on job %s attempt %s/%s: %s", job_id, attempt_number, max_attempts, exc)
        next_state, committed = fail_job_attempt(
            db,
            job_id=job_id,
            claim_token=claim_token,
            attempt_number=attempt_number,
            max_attempts=max_attempts,
            error_message=str(exc),
            recoverable=True,
        )
        if not committed:
            logger.warning("Lost fencing claim on job %s during failure recording; skipping.", job_id)
            return "stale_claim"
        if next_state == "terminal_failed":
            redis_client.xack(stream_key, group_name, message_id)
            logger.info("Job %s exhausted %s attempts and is marked failed; acked %s.", job_id, max_attempts, message_id)
        return next_state
    except Exception as exc:
        logger.exception("Non-recoverable error processing job %s.", job_id)
        next_state, committed = fail_job_attempt(
            db,
            job_id=job_id,
            claim_token=claim_token,
            attempt_number=attempt_number,
            max_attempts=max_attempts,
            error_message=str(exc),
            recoverable=False,
        )
        if committed and next_state == "terminal_failed":
            redis_client.xack(stream_key, group_name, message_id)
        return next_state

    completed = complete_job_attempt(
        db,
        job_id=job_id,
        claim_token=claim_token,
        result_summary=summary,
    )
    if not completed:
        logger.warning(
            "Old worker lost claim on job %s before committing completion; discarding result.",
            job_id,
        )
        return "stale_claim"

    redis_client.xack(stream_key, group_name, message_id)
    logger.info("Completed job %s (attempt %s, message=%s).", job_id, attempt_number, message_id)
    return "completed"


def reclaim_stale_once(
    redis_client: Any,
    session_factory: sessionmaker[Session],
    *,
    stream_key: str,
    group_name: str,
    consumer_name: str,
    stale_ms: int,
    max_attempts: int,
    processing_delay_seconds: float = 0.0,
    force_error_category: str = "",
) -> int:
    """Reclaim and process one idle pending entry via XAUTOCLAIM."""
    claimed = redis_client.xautoclaim(
        name=stream_key,
        groupname=group_name,
        consumername=consumer_name,
        min_idle_time=stale_ms,
        start_id="0-0",
        count=1,
    )
    # redis-py returns [next_start_id, [(message_id, fields), ...], deleted_ids]
    messages = claimed[1] if claimed and len(claimed) > 1 else []
    if not messages:
        return 0

    processed = 0
    for message_id, fields in messages:
        with session_factory() as db:
            process_job_message(
                db,
                redis_client,
                stream_key=stream_key,
                group_name=group_name,
                consumer_name=consumer_name,
                message_id=message_id,
                fields=fields,
                stale_ms=stale_ms,
                max_attempts=max_attempts,
                processing_delay_seconds=processing_delay_seconds,
                force_error_category=force_error_category,
            )
        processed += 1
    return processed


def run_once(
    redis_client: Any,
    session_factory: sessionmaker[Session],
    *,
    stream_key: str,
    group_name: str,
    consumer_name: str,
    block_ms: int = 2000,
    stale_ms: int = 5000,
    max_attempts: int = 3,
    read_id: str = ">",
    processing_delay_seconds: float = 0.0,
    force_error_category: str = "",
) -> int:
    """Read at most one message from the consumer group and process it."""
    entries = redis_client.xreadgroup(
        groupname=group_name,
        consumername=consumer_name,
        streams={stream_key: read_id},
        count=1,
        block=None if read_id == "0" else block_ms,
    )
    if not entries:
        return 0

    processed = 0
    for _stream_name, messages in entries:
        for message_id, fields in messages:
            with session_factory() as db:
                process_job_message(
                    db,
                    redis_client,
                    stream_key=stream_key,
                    group_name=group_name,
                    consumer_name=consumer_name,
                    message_id=message_id,
                    fields=fields,
                    stale_ms=stale_ms,
                    max_attempts=max_attempts,
                    processing_delay_seconds=processing_delay_seconds,
                    force_error_category=force_error_category,
                )
            processed += 1
    return processed


def run_worker() -> None:
    """Continuously recover stale entries with XAUTOCLAIM and process new jobs."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    settings = get_settings()
    redis_client = get_redis_client()

    while True:
        try:
            ensure_consumer_group(
                redis_client,
                settings.redis_stream_key,
                settings.redis_consumer_group,
            )
            break
        except RedisError as exc:
            logger.warning("Waiting for Redis to become ready (%s)...", exc)
            time.sleep(1.0)

    logger.info(
        "Worker '%s' listening on stream '%s' (group='%s', stale_ms=%s, max_attempts=%s).",
        settings.redis_consumer_name,
        settings.redis_stream_key,
        settings.redis_consumer_group,
        settings.claim_stale_ms,
        settings.max_attempts,
    )

    try:
        while True:
            try:
                reclaimed = reclaim_stale_once(
                    redis_client,
                    SessionLocal,
                    stream_key=settings.redis_stream_key,
                    group_name=settings.redis_consumer_group,
                    consumer_name=settings.redis_consumer_name,
                    stale_ms=settings.claim_stale_ms,
                    max_attempts=settings.max_attempts,
                    processing_delay_seconds=settings.worker_processing_delay_seconds,
                    force_error_category=settings.worker_force_error_category,
                )
                if reclaimed > 0:
                    continue

                run_once(
                    redis_client,
                    SessionLocal,
                    stream_key=settings.redis_stream_key,
                    group_name=settings.redis_consumer_group,
                    consumer_name=settings.redis_consumer_name,
                    block_ms=settings.worker_block_ms,
                    stale_ms=settings.claim_stale_ms,
                    max_attempts=settings.max_attempts,
                    read_id=">",
                    processing_delay_seconds=settings.worker_processing_delay_seconds,
                    force_error_category=settings.worker_force_error_category,
                )
            except RedisError as exc:
                logger.warning("Redis error in worker loop (%s); retrying in 1s.", exc)
                time.sleep(1.0)
                ensure_consumer_group_safe(
                    redis_client,
                    settings.redis_stream_key,
                    settings.redis_consumer_group,
                )
            except Exception:
                logger.exception("Unexpected error in worker loop; retrying in 1s.")
                time.sleep(1.0)
    except KeyboardInterrupt:
        logger.info("Worker '%s' shutting down.", settings.redis_consumer_name)


def ensure_consumer_group_safe(client: Any, stream_key: str, group_name: str) -> None:
    try:
        ensure_consumer_group(client, stream_key, group_name)
    except RedisError:
        pass


if __name__ == "__main__":
    run_worker()
