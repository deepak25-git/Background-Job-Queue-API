import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models import Job, JobAttempt, JobStatus
from app.services import calculate_sales_summary, complete_job_attempt
from app.worker import process_job_message, reclaim_stale_once, run_once


class FakeStreamRedis:
    """In-memory Redis Streams test double supporting xreadgroup, xautoclaim, and xack."""

    def __init__(
        self,
        *,
        new_messages: list[tuple[str, dict[str, str]]] | None = None,
        stale_messages: list[tuple[str, dict[str, str]]] | None = None,
    ):
        self.new_messages = list(new_messages or [])
        self.stale_messages = list(stale_messages or [])
        self.acked: list[tuple[str, str, str]] = []

    def xreadgroup(
        self,
        *,
        groupname: str,
        consumername: str,
        streams: dict[str, str],
        count: int = 1,
        block: int | None = None,
    ):
        if not self.new_messages:
            return []
        stream_key = next(iter(streams))
        msg = self.new_messages.pop(0)
        return [(stream_key, [msg])]

    def xautoclaim(
        self,
        *,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int = 1,
    ):
        if not self.stale_messages:
            return ["0-0", [], []]
        claimed = self.stale_messages[:count]
        self.stale_messages = self.stale_messages[count:]
        return ["0-0", claimed, []]

    def xack(self, stream_key: str, group_name: str, message_id: str) -> int:
        self.acked.append((stream_key, group_name, message_id))
        return 1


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


def test_calculate_sales_summary_uses_decimal_without_float_drift():
    summary = calculate_sales_summary(
        [
            {"category": "snacks", "amount": "0.10"},
            {"category": "snacks", "amount": "0.20"},
            {"category": "drinks", "amount": "12.5"},
        ]
    )

    assert summary == {
        "row_count": 3,
        "total_sales": "12.80",
        "totals_by_category": {
            "drinks": "12.50",
            "snacks": "0.30",
        },
    }


def test_worker_completes_job_persists_attempt_and_acks_after_commit(session_factory):
    with session_factory() as db:
        job = Job(
            rows=[
                {"category": "electronics", "amount": "49.99"},
                {"category": "books", "amount": "12.50"},
                {"category": "electronics", "amount": "10.01"},
            ],
            status=JobStatus.QUEUED,
            attempts=0,
        )
        db.add(job)
        db.commit()
        db.refresh(job)
        job_id = job.id

    fake_redis = FakeStreamRedis(new_messages=[("1-0", {"job_id": str(job_id)})])
    processed = run_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        group_name="jobs:workers",
        consumer_name="worker-1",
    )

    assert processed == 1
    assert fake_redis.acked == [("jobs:stream", "jobs:workers", "1-0")]

    with session_factory() as db:
        completed = db.get(Job, job_id)
        assert completed.status == JobStatus.COMPLETED
        assert completed.attempts == 1
        assert completed.claim_token is None
        assert completed.result == {
            "row_count": 3,
            "total_sales": "72.50",
            "totals_by_category": {
                "books": "12.50",
                "electronics": "60.00",
            },
        }
        attempts = list(
            db.scalars(select(JobAttempt).where(JobAttempt.job_id == job_id)).all()
        )
        assert len(attempts) == 1
        assert attempts[0].attempt_number == 1
        assert attempts[0].status == "completed"
        assert attempts[0].finished_at is not None


def test_worker_recovers_stale_running_job_via_xautoclaim(session_factory):
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=20)
    old_token = uuid.uuid4()

    with session_factory() as db:
        job = Job(
            rows=[{"category": "books", "amount": "19.99"}],
            status=JobStatus.RUNNING,
            attempts=1,
            claim_token=old_token,
            claimed_by="crashed-worker",
            claimed_at=stale_time,
        )
        db.add(job)
        db.flush()
        db.add(
            JobAttempt(
                job_id=job.id,
                attempt_number=1,
                claim_token=old_token,
                worker_name="crashed-worker",
                status="running",
                started_at=stale_time,
            )
        )
        db.commit()
        job_id = job.id

    fake_redis = FakeStreamRedis(stale_messages=[("2-0", {"job_id": str(job_id)})])
    reclaimed = reclaim_stale_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        group_name="jobs:workers",
        consumer_name="worker-2",
        stale_ms=5000,
        max_attempts=3,
    )

    assert reclaimed == 1
    assert fake_redis.acked == [("jobs:stream", "jobs:workers", "2-0")]

    with session_factory() as db:
        recovered = db.get(Job, job_id)
        assert recovered.status == JobStatus.COMPLETED
        assert recovered.attempts == 2
        assert recovered.result == {
            "row_count": 1,
            "total_sales": "19.99",
            "totals_by_category": {"books": "19.99"},
        }
        attempts = list(
            db.scalars(
                select(JobAttempt)
                .where(JobAttempt.job_id == job_id)
                .order_by(JobAttempt.attempt_number.asc())
            ).all()
        )
        assert [a.status for a in attempts] == ["failed", "completed"]
        assert [a.worker_name for a in attempts] == ["crashed-worker", "worker-2"]


def test_old_worker_cannot_overwrite_newer_attempt_result(session_factory):
    stale_time = datetime.now(timezone.utc) - timedelta(seconds=20)
    old_token = uuid.uuid4()

    with session_factory() as db:
        job = Job(
            rows=[{"category": "books", "amount": "50.00"}],
            status=JobStatus.RUNNING,
            attempts=1,
            claim_token=old_token,
            claimed_by="old-worker",
            claimed_at=stale_time,
        )
        db.add(job)
        db.flush()
        db.add(
            JobAttempt(
                job_id=job.id,
                attempt_number=1,
                claim_token=old_token,
                worker_name="old-worker",
                status="running",
                started_at=stale_time,
            )
        )
        db.commit()
        job_id = job.id

    # New worker recovers the stale job and completes it.
    fake_redis = FakeStreamRedis(stale_messages=[("3-0", {"job_id": str(job_id)})])
    reclaim_stale_once(
        fake_redis,
        session_factory,
        stream_key="jobs:stream",
        group_name="jobs:workers",
        consumer_name="new-worker",
        stale_ms=5000,
        max_attempts=3,
    )

    # Old worker wakes up with its old claim_token and tries to overwrite the result.
    with session_factory() as db:
        overwrote = complete_job_attempt(
            db,
            job_id=job_id,
            claim_token=old_token,
            result_summary={
                "row_count": 1,
                "total_sales": "999.99",
                "totals_by_category": {"books": "999.99"},
            },
        )
        assert overwrote is False

    with session_factory() as db:
        saved = db.get(Job, job_id)
        assert saved.status == JobStatus.COMPLETED
        assert saved.result["total_sales"] == "50.00"


def test_worker_retries_recoverable_error_up_to_limit_then_fails_and_acks(
    session_factory,
):
    with session_factory() as db:
        job = Job(
            rows=[{"category": "fail-test", "amount": "10.00"}],
            status=JobStatus.QUEUED,
            attempts=0,
        )
        db.add(job)
        db.commit()
        job_id = job.id

    fake_redis = FakeStreamRedis()

    # Attempt 1 -> recoverable failure, stays queued, NOT acked.
    with session_factory() as db:
        outcome1 = process_job_message(
            db,
            fake_redis,
            stream_key="jobs:stream",
            group_name="jobs:workers",
            consumer_name="worker-1",
            message_id="4-0",
            fields={"job_id": str(job_id)},
            max_attempts=3,
            force_error_category="fail-test",
        )
    assert outcome1 == "retry_pending"
    assert fake_redis.acked == []

    # Attempt 2 -> recoverable failure, stays queued, NOT acked.
    with session_factory() as db:
        outcome2 = process_job_message(
            db,
            fake_redis,
            stream_key="jobs:stream",
            group_name="jobs:workers",
            consumer_name="worker-1",
            message_id="4-0",
            fields={"job_id": str(job_id)},
            max_attempts=3,
            force_error_category="fail-test",
        )
    assert outcome2 == "retry_pending"
    assert fake_redis.acked == []

    # Attempt 3 -> exhausted, marked terminal FAILED, NOW acked.
    with session_factory() as db:
        outcome3 = process_job_message(
            db,
            fake_redis,
            stream_key="jobs:stream",
            group_name="jobs:workers",
            consumer_name="worker-1",
            message_id="4-0",
            fields={"job_id": str(job_id)},
            max_attempts=3,
            force_error_category="fail-test",
        )
    assert outcome3 == "terminal_failed"
    assert fake_redis.acked == [("jobs:stream", "jobs:workers", "4-0")]

    with session_factory() as db:
        failed_job = db.get(Job, job_id)
        assert failed_job.status == JobStatus.FAILED
        assert failed_job.attempts == 3
        assert failed_job.result is None
        assert "fail-test" in failed_job.error

        attempts = list(
            db.scalars(
                select(JobAttempt)
                .where(JobAttempt.job_id == job_id)
                .order_by(JobAttempt.attempt_number.asc())
            ).all()
        )
        assert len(attempts) == 3
        assert [a.attempt_number for a in attempts] == [1, 2, 3]
        assert all(a.status == "failed" for a in attempts)


def test_worker_acknowledges_already_completed_duplicate_without_recalculating(
    session_factory, monkeypatch
):
    original_result = {
        "row_count": 1,
        "total_sales": "99.00",
        "totals_by_category": {"existing": "99.00"},
    }
    with session_factory() as db:
        job = Job(
            rows=[{"category": "books", "amount": "10.00"}],
            status=JobStatus.COMPLETED,
            attempts=1,
            result=original_result,
        )
        db.add(job)
        db.commit()
        job_id = job.id

    def fail_if_called(*_args, **_kwargs):
        raise AssertionError("calculate_sales_summary should not run for completed jobs")

    monkeypatch.setattr("app.worker.calculate_sales_summary", fail_if_called)

    fake_redis = FakeStreamRedis()
    with session_factory() as db:
        outcome = process_job_message(
            db,
            fake_redis,
            stream_key="jobs:stream",
            group_name="jobs:workers",
            consumer_name="worker-1",
            message_id="5-0",
            fields={"job_id": str(job_id)},
        )

    assert outcome == "already_terminal"
    assert fake_redis.acked == [("jobs:stream", "jobs:workers", "5-0")]

    with session_factory() as db:
        saved = db.get(Job, job_id)
        assert saved.attempts == 1
        assert saved.result == original_result


def test_worker_does_not_ack_when_final_db_commit_fails(session_factory):
    with session_factory() as db:
        job = Job(
            rows=[{"category": "books", "amount": "10.00"}],
            status=JobStatus.QUEUED,
            attempts=0,
        )
        db.add(job)
        db.commit()
        job_id = job.id

    fake_redis = FakeStreamRedis()
    with session_factory() as db:
        original_commit = db.commit
        commit_calls = 0

        def commit_fail_on_second():
            nonlocal commit_calls
            commit_calls += 1
            if commit_calls == 2:
                raise RuntimeError("Simulated DB commit failure")
            original_commit()

        db.commit = commit_fail_on_second
        with pytest.raises(RuntimeError, match="Simulated DB commit failure"):
            process_job_message(
                db,
                fake_redis,
                stream_key="jobs:stream",
                group_name="jobs:workers",
                consumer_name="worker-1",
                message_id="6-0",
                fields={"job_id": str(job_id)},
            )

    assert fake_redis.acked == []
