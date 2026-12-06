import uuid

from fastapi import Depends, FastAPI, HTTPException, Query, status
from sqlalchemy.orm import Session

from app import services
from app.config import get_settings
from app.database import get_db
from app.models import JobStatus
from app.schemas import (
    JobCreateRequest,
    JobCreateResponse,
    JobDetailResponse,
    JobListResponse,
)

settings = get_settings()

app = FastAPI(
    title=settings.app_name,
    version="0.3.0",
    description="Submit sales jobs and retrieve summaries processed by a background worker.",
)


@app.get("/health", tags=["Health"])
def health_check() -> dict[str, str]:
    """Basic liveness endpoint to confirm the API process is running."""
    return {"status": "ok"}


@app.post(
    "/jobs",
    response_model=JobCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Jobs"],
)
def submit_job(
    payload: JobCreateRequest,
    db: Session = Depends(get_db),
) -> JobCreateResponse:
    """Validate sales rows, commit job + outbox row atomically, and return HTTP 202."""
    job = services.create_job(db, payload)
    return JobCreateResponse.model_validate(job)


@app.get(
    "/jobs/{job_id}",
    response_model=JobDetailResponse,
    response_model_exclude_none=True,
    tags=["Jobs"],
)
def get_job_status(
    job_id: uuid.UUID,
    db: Session = Depends(get_db),
) -> JobDetailResponse:
    """Return status, attempts, and result/error when present for a job ID."""
    job = services.get_job(db, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} was not found.",
        )
    return JobDetailResponse.model_validate(job)


@app.get(
    "/jobs",
    response_model=JobListResponse,
    response_model_exclude_none=True,
    tags=["Jobs"],
)
def list_jobs(
    job_status: JobStatus | None = Query(
        default=None,
        alias="status",
        description="Filter jobs by status (queued, running, completed, failed).",
    ),
    limit: int = Query(
        default=20,
        ge=1,
        le=100,
        description="Maximum number of jobs to return (1 to 100).",
    ),
    offset: int = Query(
        default=0,
        ge=0,
        description="Number of jobs to skip before returning results.",
    ),
    db: Session = Depends(get_db),
) -> JobListResponse:
    """List jobs newest-first with optional status filtering and bounded pagination."""
    jobs, total = services.list_jobs(db, status=job_status, limit=limit, offset=offset)
    return JobListResponse(
        items=[JobDetailResponse.model_validate(job) for job in jobs],
        total=total,
        limit=limit,
        offset=offset,
    )
