# Background Job Queue API

A FastAPI backend that accepts sales data, processes it in a background worker, and lets clients fetch the result by job ID. The project demonstrates asynchronous job processing with PostgreSQL, Redis Streams, and a transactional outbox.

## Quick start

Install Docker with the Compose plugin, then run these commands from the repository root.

```sh
docker compose up --build -d
docker compose ps -a
```

Compose starts PostgreSQL and Redis, applies the Alembic migrations, then starts the API, publisher, and worker. The one-off `migrate` service should exit with code 0.

Open [Swagger UI](http://localhost:8000/docs) or check the [API liveness endpoint](http://localhost:8000/health).

### Submit a job

In Swagger, open `POST /jobs` and send this body:

```json
{
  "rows": [
    {"category": "electronics", "amount": "49.99"},
    {"category": "books", "amount": "12.50"},
    {"category": "electronics", "amount": "10.01"}
  ]
}
```

The API returns HTTP 202 with a job ID. Copy that ID into `GET /jobs/{job_id}` and poll until the status is `completed`. The response's `result` should be:

```json
{
  "row_count": 3,
  "total_sales": "72.50",
  "totals_by_category": {
    "books": "12.50",
    "electronics": "60.00"
  }
}
```

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/health` | Check API process liveness |
| POST | `/jobs` | Validate sales rows and accept a job |
| GET | `/jobs/{job_id}` | Fetch status, attempts, and any result or error |
| GET | `/jobs?status=completed&limit=20&offset=0` | List jobs newest first with filters and pagination |

Use positive amounts and nonblank category names. Pass monetary amounts as strings to preserve the submitted decimal precision. The worker uses Python's `Decimal` and returns totals as strings rounded to two decimal places.

## How it works

1. The API commits the job and its outbox event in the same PostgreSQL transaction. Job submission can succeed while Redis is offline.
2. The publisher relays pending job IDs to Redis Streams. PostgreSQL stores the payload, job state, and execution history.
3. A worker claims the job and records an attempt. It commits the result before acknowledging the stream message. A recoverable error leaves the message pending for another attempt.
4. The worker uses `XAUTOCLAIM` to reclaim abandoned messages. A claim token prevents an older attempt from overwriting a newer result. Duplicate messages for completed or failed jobs are acknowledged without rerunning the job.

Jobs progress through `queued`, `running`, and `completed` or `failed`. Recoverable failures can return a job to `queued`. The default attempt limit is three.

## Repository layout

| Path | Purpose |
| --- | --- |
| `app/main.py`, `app/schemas.py` | FastAPI routes and request/response validation |
| `app/models.py`, `app/services.py` | Database models, job lifecycle, and sales aggregation |
| `app/outbox_publisher.py`, `app/worker.py` | Background processes |
| `app/config.py`, `app/database.py`, `app/redis_client.py` | Settings and connections |
| `alembic/` | PostgreSQL migrations |
| `tests/` | API, publisher, and worker tests |
| [docs/development.md](docs/development.md) | Local setup, configuration, and failure demos |

## Tests

With a Python 3.12 environment active:

```sh
python -m pip install -r requirements.txt
python -m pytest -q
```

These tests use SQLite and Redis test doubles. Use the [failure demos](docs/development.md#failure-demos) to exercise the Compose stack with PostgreSQL and Redis.

Stop the local stack with `docker compose down`. The Compose volumes retain job and stream data. The stack uses local development credentials and exposes an unauthenticated API, so run it in a trusted environment.
