import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models import OutboxEvent
from app.outbox_publisher import run_publisher_once
from app.schemas import JobCreateRequest
from app.services import create_job


class FakePublisherRedis:
    """In-memory Redis stand-in for testing outbox publishing and retry."""

    def __init__(self, *, fail_xadd: bool = False):
        self.fail_xadd = fail_xadd
        self.messages: list[tuple[str, dict[str, str]]] = []

    def xadd(self, stream_key: str, fields: dict[str, str]) -> str:
        if self.fail_xadd:
            raise RedisConnectionError("Redis is down")
        self.messages.append((stream_key, fields))
        return f"170000000000-{len(self.messages)}"


@pytest.fixture()
def session_factory():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine)
    factory = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    try:
        yield factory
    finally:
        Base.metadata.drop_all(bind=engine)
        engine.dispose()


def test_outbox_publisher_marks_entry_published_after_redis_confirms(session_factory):
    with session_factory() as db:
        job = create_job(
            db,
            JobCreateRequest(rows=[{"category": "books", "amount": "15.00"}]),
        )
        job_id = job.id

    fake_redis = FakePublisherRedis()
    published, failed = run_publisher_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        batch_size=10,
    )

    assert (published, failed) == (1, 0)
    assert fake_redis.messages == [("jobs:stream", {"job_id": str(job_id)})]

    with session_factory() as db:
        entry = db.scalar(select(OutboxEvent).where(OutboxEvent.job_id == job_id))
        assert entry is not None
        assert entry.published_at is not None
        assert entry.publish_attempts == 1
        assert entry.last_error is None


def test_outbox_publisher_keeps_failed_publishes_pending_and_retries_later(
    session_factory,
):
    with session_factory() as db:
        job = create_job(
            db,
            JobCreateRequest(rows=[{"category": "electronics", "amount": "25.00"}]),
        )
        job_id = job.id

    fake_redis = FakePublisherRedis(fail_xadd=True)
    published, failed = run_publisher_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        batch_size=10,
    )

    assert (published, failed) == (0, 1)
    assert fake_redis.messages == []

    with session_factory() as db:
        entry = db.scalar(select(OutboxEvent).where(OutboxEvent.job_id == job_id))
        assert entry.published_at is None
        assert entry.publish_attempts == 1
        assert "Redis is down" in entry.last_error

    # Simulate Redis coming back online on the next poll.
    fake_redis.fail_xadd = False
    published2, failed2 = run_publisher_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        batch_size=10,
    )

    assert (published2, failed2) == (1, 0)
    assert fake_redis.messages == [("jobs:stream", {"job_id": str(job_id)})]

    with session_factory() as db:
        entry = db.scalar(select(OutboxEvent).where(OutboxEvent.job_id == job_id))
        assert entry.published_at is not None
        assert entry.publish_attempts == 2
        assert entry.last_error is None
