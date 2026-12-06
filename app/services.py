import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.orm import Session

from app.models import Job, JobAttempt, JobStatus, OutboxEvent
from app.schemas import JobCreateRequest, SalesRow

MONEY_QUANT = Decimal("0.01")


class RecoverableProcessingError(RuntimeError):
    """Error indicating a transient processing failure that may succeed on retry."""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def format_money(amount: Decimal) -> str:
    """Round a Decimal to 2 decimal places and serialize it as a string for JSON."""
    return str(amount.quantize(MONEY_QUANT, rounding=ROUND_HALF_UP))


def serialize_sales_rows(rows: list[SalesRow]) -> list[dict[str, str]]:
    """Convert validated SalesRow objects into JSON-safe dicts preserving Decimal precision."""
    return [
        {
            "category": row.category,
            # Store Decimal as a string in JSONB so binary float precision is never introduced.
            "amount": str(row.amount),
        }
        for row in rows
    ]


def calculate_sales_summary(
    rows: list[dict[str, Any]],
    *,
    force_error_category: str = "",
) -> dict[str, Any]:
    """Compute row count, total sales, and category totals using Decimal arithmetic."""
    if not isinstance(rows, list) or not rows:
        raise ValueError("Job has no sales rows to process.")

    total_sales = Decimal("0")
    totals_by_category: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
    normalized_fault_category = force_error_category.strip()

    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValueError(f"Row {index} must be an object.")

        raw_category = row.get("category")
        if not isinstance(raw_category, str) or not raw_category.strip():
            raise ValueError(f"Row {index} has a blank or invalid category.")
        category = raw_category.strip()

        if normalized_fault_category and category == normalized_fault_category:
            raise RecoverableProcessingError(
                f"Simulated recoverable failure for category '{category}'."
            )

        raw_amount = row.get("amount")
        if isinstance(raw_amount, bool) or raw_amount is None:
            raise ValueError(f"Row {index} has an invalid amount.")

        try:
            amount = Decimal(str(raw_amount))
        except InvalidOperation as exc:
            raise ValueError(f"Row {index} has a non-numeric amount.") from exc

        if not amount.is_finite() or amount <= Decimal("0"):
            raise ValueError(f"Row {index} amount must be finite and greater than zero.")

        total_sales += amount
        totals_by_category[category] += amount

    return {
        "row_count": len(rows),
        "total_sales": format_money(total_sales),
        "totals_by_category": {
            category: format_money(subtotal)
            for category, subtotal in sorted(totals_by_category.items())
        },
    }


def create_job(db: Session, payload: JobCreateRequest) -> Job:
    """Persist a new job and its transactional outbox entry in a single DB transaction."""
    job = Job(
        id=uuid.uuid4(),
        rows=serialize_sales_rows(payload.rows),
        status=JobStatus.QUEUED,
        attempts=0,
    )
    outbox_entry = OutboxEvent(job_id=job.id)
    db.add(job)
    db.add(outbox_entry)
    db.commit()
    db.refresh(job)
    return job


def get_job(db: Session, job_id: uuid.UUID) -> Job | None:
    """Fetch a single job by its UUID, or return None if it does not exist."""
    stmt = select(Job).where(Job.id == job_id)
    return db.scalar(stmt)


def list_jobs(
    db: Session,
    *,
    status: JobStatus | None = None,
    limit: int = 20,
    offset: int = 0,
) -> tuple[list[Job], int]:
    """Return a page of jobs sorted newest-first (with ID tie-breaker) and the total count."""
    filters = []
    if status is not None:
        filters.append(Job.status == status)

    count_stmt = select(func.count()).select_from(Job).where(*filters)
    total = db.scalar(count_stmt) or 0

    items_stmt = (
        select(Job)
        .where(*filters)
        .order_by(Job.created_at.desc(), Job.id.desc())
        .limit(limit)
        .offset(offset)
    )
    items = list(db.scalars(items_stmt).all())
    return items, total


def claim_job_for_processing(
    db: Session,
    *,
    job_id: uuid.UUID,
    worker_name: str,
    stale_ms: int,
    max_attempts: int,
    now: datetime | None = None,
) -> tuple[str, Job | None, uuid.UUID | None]:
    """Atomically claim a queued job or recover a stale running claim.

    Returns (outcome, job, claim_token) where outcome is one of:
    'claimed', 'not_found', 'terminal', 'active_elsewhere', 'exhausted', 'not_claimable'.
    """
    current_time = now or _utcnow()
    stale_before = current_time - timedelta(milliseconds=stale_ms)
    claim_token = uuid.uuid4()

    claim_stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            or_(
                Job.status == JobStatus.QUEUED,
                and_(
                    Job.status == JobStatus.RUNNING,
                    Job.claimed_at.is_not(None),
                    Job.claimed_at < stale_before,
                ),
            ),
            Job.attempts < max_attempts,
        )
        .values(
            status=JobStatus.RUNNING,
            attempts=Job.attempts + 1,
            claim_token=claim_token,
            claimed_by=worker_name,
            claimed_at=current_time,
            error=None,
            updated_at=current_time,
        )
    )
    res = db.execute(claim_stmt)
    if res.rowcount == 1:
        # Close any prior abandoned running attempt before recording the new attempt.
        db.execute(
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.status == "running",
            )
            .values(
                status="failed",
                error="Claim timed out and was recovered by another attempt.",
                finished_at=current_time,
            )
        )
        job = db.get(Job, job_id)
        db.add(
            JobAttempt(
                job_id=job_id,
                attempt_number=job.attempts,
                claim_token=claim_token,
                worker_name=worker_name,
                status="running",
                started_at=current_time,
            )
        )
        db.commit()
        db.refresh(job)
        return "claimed", job, claim_token

    job = db.get(Job, job_id)
    if job is None:
        return "not_found", None, None

    if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        return "terminal", job, None

    if job.status == JobStatus.RUNNING and job.claimed_at is not None:
        if _as_utc(job.claimed_at) >= stale_before:
            return "active_elsewhere", job, None

        if job.attempts >= max_attempts:
            exhausted_error = (
                f"Maximum attempts ({max_attempts}) exhausted after worker crash or timeout."
            )
            db.execute(
                update(JobAttempt)
                .where(
                    JobAttempt.job_id == job_id,
                    JobAttempt.status == "running",
                )
                .values(
                    status="failed",
                    error=exhausted_error,
                    finished_at=current_time,
                )
            )
            db.execute(
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status == JobStatus.RUNNING,
                    Job.attempts >= max_attempts,
                )
                .values(
                    status=JobStatus.FAILED,
                    result=None,
                    error=exhausted_error,
                    claim_token=None,
                    claimed_by=None,
                    claimed_at=None,
                    updated_at=current_time,
                )
            )
            db.commit()
            db.refresh(job)
            return "exhausted", job, None

    return "not_claimable", job, None


def complete_job_attempt(
    db: Session,
    *,
    job_id: uuid.UUID,
    claim_token: uuid.UUID,
    result_summary: dict[str, Any],
    now: datetime | None = None,
) -> bool:
    """Persist a completed result only if our claim_token still owns the job."""
    current_time = now or _utcnow()
    res = db.execute(
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == JobStatus.RUNNING,
            Job.claim_token == claim_token,
        )
        .values(
            status=JobStatus.COMPLETED,
            result=result_summary,
            error=None,
            claim_token=None,
            claimed_by=None,
            claimed_at=None,
            updated_at=current_time,
        )
    )
    if res.rowcount != 1:
        db.rollback()
        return False

    db.execute(
        update(JobAttempt)
        .where(
            JobAttempt.job_id == job_id,
            JobAttempt.claim_token == claim_token,
        )
        .values(
            status="completed",
            error=None,
            finished_at=current_time,
        )
    )
    db.commit()
    return True


def fail_job_attempt(
    db: Session,
    *,
    job_id: uuid.UUID,
    claim_token: uuid.UUID,
    attempt_number: int,
    max_attempts: int,
    error_message: str,
    recoverable: bool,
    now: datetime | None = None,
) -> tuple[str, bool]:
    """Record an attempt failure using claim_token fencing.

    Returns (next_state, committed) where next_state is 'retry_pending',
    'terminal_failed', or 'stale_claim'.
    """
    current_time = now or _utcnow()
    should_retry = recoverable and attempt_number < max_attempts
    target_status = JobStatus.QUEUED if should_retry else JobStatus.FAILED

    res = db.execute(
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == JobStatus.RUNNING,
            Job.claim_token == claim_token,
        )
        .values(
            status=target_status,
            result=None,
            error=error_message,
            claim_token=None,
            claimed_by=None,
            claimed_at=None,
            updated_at=current_time,
        )
    )
    if res.rowcount != 1:
        db.rollback()
        return "stale_claim", False

    db.execute(
        update(JobAttempt)
        .where(
            JobAttempt.job_id == job_id,
            JobAttempt.claim_token == claim_token,
        )
        .values(
            status="failed",
            error=error_message,
            finished_at=current_time,
        )
    )
    db.commit()
    return ("retry_pending" if should_retry else "terminal_failed"), True
