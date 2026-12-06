# Development and recovery demos

## Run the Python processes locally

Use Python 3.12 and a virtual environment. Create it with `python -m venv .venv`, then activate it with `source .venv/bin/activate` in a POSIX shell or `.\.venv\Scripts\Activate.ps1` in PowerShell.

1. Copy `.env.example` to `.env`. Edit the connection URLs if you use existing local services.
2. Start PostgreSQL and Redis 7. To use the repository's containers for those services only, run `docker compose up -d postgres redis`.
3. Install dependencies and migrate the database.

```sh
python -m pip install -r requirements.txt
alembic upgrade head
```

Run each of these commands in a separate terminal with the virtual environment active.

| Process | Command |
| --- | --- |
| API | `uvicorn app.main:app --reload` |
| Outbox publisher | `python -m app.outbox_publisher` |
| Worker | `python -m app.worker` |

## Configuration

| Setting | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | Local `job_queue` database | PostgreSQL connection for host-run processes |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection for host-run processes |
| `REDIS_STREAM_KEY` | `jobs:stream` | Stream carrying job IDs |
| `REDIS_CONSUMER_GROUP` | `jobs:workers` | Worker consumer group |
| `REDIS_CONSUMER_NAME` | `worker-1` | Consumer identity. Use distinct names for separate workers. |
| `WORKER_BLOCK_MS` | `2000` | Maximum wait when reading new messages |
| `CLAIM_STALE_MS` | `5000` | Idle threshold used for recovery. Keep it above normal job processing time. |
| `MAX_ATTEMPTS` | `3` | Total processing attempts per job |
| `OUTBOX_POLL_INTERVAL_MS` | `500` | Delay between publisher polls when idle or retrying |
| `OUTBOX_BATCH_SIZE` | `50` | Maximum outbox entries per poll |

Compose sets URLs using its service names and accepts `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB` overrides. For local demos, `WORKER_PROCESSING_DELAY_SECONDS` adds an artificial delay and `WORKER_FORCE_ERROR_CATEGORY` simulates a recoverable error for a chosen category.

## Failure demos

Start the full Compose stack before running these demos. Submit and poll jobs using [Swagger UI](http://localhost:8000/docs). See the [README](../README.md#submit-a-job) for the successful run and expected totals.

### Recover an interrupted worker

1. Set `WORKER_PROCESSING_DELAY_SECONDS=30` in the Compose `.env` file and run `docker compose up -d --force-recreate worker`.
2. Submit `{"rows":[{"category":"books","amount":"25.00"}]}`. As soon as the job is `running` with one attempt, run `docker compose stop -t 0 worker`.
3. Restore the delay to `0`, then run `docker compose up -d --force-recreate worker`.
4. Poll the same job ID. Once the abandoned claim can be reclaimed, expect `completed`, two attempts, and total sales of `"25.00"`.

### Submit while Redis is unavailable

1. Run `docker compose stop redis`.
2. Submit `{"rows":[{"category":"books","amount":"99.00"}]}`. Expect HTTP 202 and a job that remains `queued` with zero attempts.
3. Run `docker compose start redis` and poll the same job ID. Expect `completed` with total sales of `"99.00"`.

### Exhaust the processing attempts

1. Set `WORKER_FORCE_ERROR_CATEGORY=fail-test` in the Compose `.env` file and run `docker compose up -d --force-recreate worker`.
2. Submit `{"rows":[{"category":"fail-test","amount":"10.00"}]}`. Poll until the job reaches `failed`. With the defaults, expect three attempts and a simulated recoverable error in the response.
3. Clear the setting and recreate the worker before submitting more jobs.

View background activity with `docker compose logs -f worker outbox_publisher`.
