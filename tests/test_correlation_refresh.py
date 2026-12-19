"""CorrelationRegistry.refresh() — corrected TTL extension semantics.

Previously refresh() called redis.exists() (a no-op for TTL extension, LIM-05).
Corrected to call redis.expire(), extending the TTL from last activity.

Also verifies that create() establishes an initial TTL (required for refresh to work).
"""

import asyncio
from datetime import datetime, timezone

import pytest
from redis.asyncio import Redis

from shared.correlation.registry import CorrelationRegistry


REDIS_URL = "redis://localhost:6380/0"


@pytest.mark.asyncio
async def test_create_sets_initial_ttl():
    """create() must set ex=ttl_seconds so the key has a finite TTL."""
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    registry = CorrelationRegistry(redis, ttl_seconds=60)

    record = await registry.create(
        "ttl-test",
        datetime.now(timezone.utc),
        {"test": "create_initial_ttl"},
    )
    try:
        ttl = await redis.ttl(f"oaf:correlation:{record.correlation_id}")
        # TTL must be positive and within the configured window
        assert 0 < ttl <= 60
    finally:
        await registry.delete(record.correlation_id)
        await redis.aclose()


@pytest.mark.asyncio
async def test_refresh_extends_ttl():
    """refresh() must extend the TTL from the time of the call."""
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    # Short TTL so we can verify extension without waiting long
    registry = CorrelationRegistry(redis, ttl_seconds=10)

    record = await registry.create(
        "ttl-refresh-test",
        datetime.now(timezone.utc),
        {"test": "refresh_extends_ttl"},
    )
    key = f"oaf:correlation:{record.correlation_id}"

    try:
        ttl_after_create = await redis.ttl(key)
        assert ttl_after_create > 0

        # Wait so the TTL decrements a little
        await asyncio.sleep(1)
        ttl_before_refresh = await redis.ttl(key)
        assert ttl_before_refresh < ttl_after_create

        result = await registry.refresh(record.correlation_id)
        assert result is True

        ttl_after_refresh = await redis.ttl(key)
        # TTL must be reset to the full configured window (within 1s tolerance)
        assert ttl_after_refresh >= ttl_before_refresh
        # And must be close to the full configured window
        assert ttl_after_refresh >= 9
    finally:
        await registry.delete(record.correlation_id)
        await redis.aclose()


@pytest.mark.asyncio
async def test_refresh_returns_false_for_absent_key():
    """refresh() on a non-existent correlation_id returns False."""
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    registry = CorrelationRegistry(redis, ttl_seconds=60)

    from uuid import uuid4
    absent_id = uuid4()

    try:
        result = await registry.refresh(absent_id)
        assert result is False
    finally:
        await redis.aclose()


@pytest.mark.asyncio
async def test_refresh_does_not_recreate_deleted_record():
    """refresh() must not resurrect a deleted correlation record."""
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    registry = CorrelationRegistry(redis, ttl_seconds=60)

    record = await registry.create(
        "ttl-delete-test",
        datetime.now(timezone.utc),
        {"test": "refresh_no_recreate"},
    )

    await registry.delete(record.correlation_id)
    assert not await registry.exists(record.correlation_id)

    result = await registry.refresh(record.correlation_id)
    assert result is False
    assert not await registry.exists(record.correlation_id)

    await redis.aclose()
