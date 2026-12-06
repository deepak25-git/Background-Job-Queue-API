import uuid
from functools import lru_cache

from redis import Redis
from redis.exceptions import ResponseError

from app.config import get_settings


@lru_cache
def get_redis_client() -> Redis:
    """Return a shared Redis client backed by a connection pool."""
    settings = get_settings()
    return Redis.from_url(settings.redis_url, decode_responses=True)


def get_redis() -> Redis:
    """FastAPI dependency returning the Redis client."""
    return get_redis_client()


def ensure_consumer_group(client: Redis, stream_key: str, group_name: str) -> None:
    """Create the Redis consumer group (and stream) if it does not already exist."""
    try:
        client.xgroup_create(
            name=stream_key,
            groupname=group_name,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def publish_job_id(client: Redis, stream_key: str, job_id: uuid.UUID | str) -> str:
    """Publish a job ID to the Redis Stream and return the created stream message ID."""
    return client.xadd(stream_key, {"job_id": str(job_id)})
