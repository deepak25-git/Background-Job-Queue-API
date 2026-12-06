import uuid
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base, get_db
from app.main import app
from app.models import Job, JobStatus, OutboxEvent


@pytest.fixture()
def db_session():
    """Create an isolated in-memory database session per test."""
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine)
    TestingSessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    session = TestingSessionLocal()
    try:
        yield session
    finally:
        session.close()
        Base.metadata.drop_all(bind=engine)
        engine.dispose()


@pytest.fixture()
def client(db_session: Session):
    """FastAPI TestClient wired to the test database session."""
    app.dependency_overrides[get_db] = lambda: db_session
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def test_submit_valid_job_returns_202_and_writes_job_and_outbox_atomically(
    client: TestClient, db_session: Session
):
    response = client.post(
        "/jobs",
        json={
            "rows": [
                {"category": "  electronics ", "amount": "19.99"},
                {"category": "books", "amount": 12.5},
            ]
        },
    )

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "queued"
    job_id = uuid.UUID(body["id"])

    saved_job = db_session.get(Job, job_id)
    assert saved_job is not None
    assert saved_job.status == JobStatus.QUEUED
    assert saved_job.attempts == 0
    assert saved_job.result is None
    assert saved_job.error is None
    assert saved_job.rows == [
        {"category": "electronics", "amount": "19.99"},
        {"category": "books", "amount": "12.5"},
    ]
    assert Decimal(saved_job.rows[0]["amount"]) == Decimal("19.99")
    assert Decimal(saved_job.rows[1]["amount"]) == Decimal("12.5")

    outbox_rows = list(
        db_session.scalars(select(OutboxEvent).where(OutboxEvent.job_id == job_id)).all()
    )
    assert len(outbox_rows) == 1
    assert outbox_rows[0].published_at is None
    assert outbox_rows[0].publish_attempts == 0


@pytest.mark.parametrize(
    "payload",
    [
        {"rows": []},
        {"rows": [{"category": "   ", "amount": "10.00"}]},
        {"rows": [{"category": "", "amount": "10.00"}]},
        {"rows": [{"category": "books", "amount": "0"}]},
        {"rows": [{"category": "books", "amount": "-5.25"}]},
        {"rows": [{"category": "books", "amount": "not-a-number"}]},
        {"rows": [{"category": "books", "amount": "NaN"}]},
        {"rows": [{"category": "books", "amount": "Infinity"}]},
        {"rows": [{"category": "books", "amount": True}]},
        {"rows": [{"category": "books", "amount": ""}]},
    ],
)
def test_submit_invalid_job_returns_422(client: TestClient, payload: dict):
    response = client.post("/jobs", json=payload)
    assert response.status_code == 422


def test_get_job_returns_details_and_omits_absent_result_and_error(
    client: TestClient,
):
    create_resp = client.post(
        "/jobs",
        json={"rows": [{"category": "clothing", "amount": "45.00"}]},
    )
    job_id = create_resp.json()["id"]

    get_resp = client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 200
    data = get_resp.json()
    assert data["id"] == job_id
    assert data["status"] == "queued"
    assert data["attempts"] == 0
    assert "result" not in data
    assert "error" not in data


def test_get_job_includes_result_or_error_when_present(
    client: TestClient, db_session: Session
):
    completed_job = Job(
        rows=[{"category": "books", "amount": "10.00"}],
        status=JobStatus.COMPLETED,
        attempts=1,
        result={"total": "10.00"},
    )
    failed_job = Job(
        rows=[{"category": "books", "amount": "10.00"}],
        status=JobStatus.FAILED,
        attempts=3,
        error="Simulated failure",
    )
    db_session.add_all([completed_job, failed_job])
    db_session.commit()

    completed_resp = client.get(f"/jobs/{completed_job.id}")
    assert completed_resp.status_code == 200
    assert completed_resp.json()["result"] == {"total": "10.00"}
    assert "error" not in completed_resp.json()

    failed_resp = client.get(f"/jobs/{failed_job.id}")
    assert failed_resp.status_code == 200
    assert failed_resp.json()["error"] == "Simulated failure"
    assert "result" not in failed_resp.json()


def test_get_missing_job_returns_404(client: TestClient):
    missing_id = uuid.uuid4()
    response = client.get(f"/jobs/{missing_id}")
    assert response.status_code == 404


def test_list_jobs_filtering_pagination_and_stable_ordering(
    client: TestClient, db_session: Session
):
    t1 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 1, 12, 5, 0, tzinfo=timezone.utc)

    id_low = uuid.UUID("00000000-0000-0000-0000-000000000001")
    id_high = uuid.UUID("00000000-0000-0000-0000-000000000002")
    id_old = uuid.UUID("00000000-0000-0000-0000-000000000003")

    db_session.add_all(
        [
            Job(
                id=id_old,
                rows=[{"category": "a", "amount": "1.00"}],
                status=JobStatus.QUEUED,
                created_at=t1,
                updated_at=t1,
            ),
            Job(
                id=id_low,
                rows=[{"category": "b", "amount": "2.00"}],
                status=JobStatus.QUEUED,
                created_at=t2,
                updated_at=t2,
            ),
            Job(
                id=id_high,
                rows=[{"category": "c", "amount": "3.00"}],
                status=JobStatus.COMPLETED,
                attempts=1,
                result={"total": "3.00"},
                created_at=t2,
                updated_at=t2,
            ),
        ]
    )
    db_session.commit()

    all_resp = client.get("/jobs?limit=2&offset=0")
    assert all_resp.status_code == 200
    all_body = all_resp.json()
    assert all_body["total"] == 3
    assert all_body["limit"] == 2
    assert all_body["offset"] == 0
    assert [item["id"] for item in all_body["items"]] == [str(id_high), str(id_low)]

    page2_resp = client.get("/jobs?limit=2&offset=2")
    assert page2_resp.status_code == 200
    assert [item["id"] for item in page2_resp.json()["items"]] == [str(id_old)]

    filtered_resp = client.get("/jobs?status=queued")
    assert filtered_resp.status_code == 200
    filtered_body = filtered_resp.json()
    assert filtered_body["total"] == 2
    assert [item["id"] for item in filtered_body["items"]] == [str(id_low), str(id_old)]

    invalid_limit_resp = client.get("/jobs?limit=500")
    assert invalid_limit_resp.status_code == 422

    invalid_status_resp = client.get("/jobs?status=unknown")
    assert invalid_status_resp.status_code == 422
