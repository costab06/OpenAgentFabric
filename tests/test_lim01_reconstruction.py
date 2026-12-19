"""LIM-01: step=completed + terminal=absent → reconstruction.

Covers three paths in process_message when claim.status == "completed":
  1. terminal=committed  → reconcile PEL (normal replay, existing path)
  2. terminal=None       → reconstruct_committed_terminal (LIM-01 fix)
  3. terminal=None, event_id mismatch → StepConflict(OAF_AMBIGUOUS_COMPLETION)
  4. terminal=dead_lettered → StepConflict

Tests 1 and 2 require real Redis (port 6380).
Tests 3 and 4 use mocks.
"""

import hashlib
from datetime import datetime, timezone
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from shared.agent.base import BaseAgent
from shared.correlation.registry import CorrelationRegistry
from shared.eventbus.events import (
    DocumentDiscoveredEvent,
    DocumentDiscoveredPayload,
    EventType,
)
from shared.eventbus.redis import RedisEventBus
from shared.models import AgentName
from shared.workflow.registry import StepClaim, StepConflict


# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------

class _CountingAgent(BaseAgent):
    def __init__(self, bus, registry, stream="oaf.test.lim01", **kwargs):
        super().__init__(
            name=AgentName.FETCHER,
            event_bus=bus,
            correlation_registry=registry,
            subscribed_event_types={EventType.DOCUMENT_DISCOVERED},
            stream=stream,
            **kwargs,
        )
        self.calls = 0

    async def handle_event(self, event):
        self.calls += 1
        return []


def _make_event(correlation_id: UUID) -> DocumentDiscoveredEvent:
    return DocumentDiscoveredEvent(
        source_agent=AgentName.WATCHER,
        correlation_id=correlation_id,
        payload=DocumentDiscoveredPayload(
            cik="0000320193",
            accession_number="0000320193-24-000999",
            company_name="Apple Inc.",
            filing_type="10-K",
            filing_date="2024-01-01",
            filing_url="https://www.sec.gov/lim01-test",
        ),
    )


def _mock_agent():
    return _CountingAgent(AsyncMock(), AsyncMock())


# ---------------------------------------------------------------------------
# Integration test 1: normal completed-step replay (existing path confirmed)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_completed_step_with_terminal_reconciles_pel():
    """step=completed + terminal=committed → reconcile PEL, no re-processing."""
    bus = RedisEventBus("redis://localhost:6380/0")
    registry = CorrelationRegistry(bus.redis)
    unique = uuid4().hex
    stream = f"oaf.test.lim01.replay.{unique}"
    agent = _CountingAgent(bus, registry, stream, consumer="consumer-a")

    record = await registry.create(
        "lim01-replay",
        datetime.now(timezone.utc),
        {"u": unique},
    )
    event = _make_event(UUID(str(record.correlation_id)))

    terminal_key = f"oaf:terminal:{stream}:{agent.group}:{event.event_id}"
    terminal_msg_key = f"oaf:terminal-message:{stream}:{agent.group}:{event.event_id}"
    step_key = (
        f"oaf:workflow:step:{event.correlation_id}:"
        f"{agent.name}:{event.event_id}"
    )

    try:
        # First delivery — full processing
        message_id_1 = await bus.publish(stream, event)
        async for mid, _ in bus.subscribe(
            stream=stream, group=agent.group,
            consumer=agent.consumer, block_ms=200,
        ):
            assert mid == message_id_1
            break
        await agent.process_message(message_id_1, event)
        assert agent.calls == 1
        assert await bus.get_terminal_state(stream, agent.group, event.event_id) == "committed"

        # Second delivery of the same event (same content, new message_id)
        message_id_2 = await bus.publish(stream, event)
        async for mid, _ in bus.subscribe(
            stream=stream, group=agent.group,
            consumer=agent.consumer, block_ms=200,
        ):
            assert mid == message_id_2
            break
        await agent.process_message(message_id_2, event)

        # Handler must not fire again
        assert agent.calls == 1
        # Both messages ACKed
        pending = await bus.redis.xpending(stream, agent.group)
        assert pending["pending"] == 0

    finally:
        await bus.redis.delete(stream, terminal_key, terminal_msg_key, step_key)
        await bus.redis.delete(f"oaf:correlation:{record.correlation_id}")
        await bus.close()


# ---------------------------------------------------------------------------
# Integration test 2: LIM-01 — step=completed, terminal=absent → reconstruct
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_lim01_reconstruction_acks_without_reprocessing():
    """step=completed + terminal=absent (data loss) → reconstruct, no re-run."""
    bus = RedisEventBus("redis://localhost:6380/0")
    registry = CorrelationRegistry(bus.redis)
    unique = uuid4().hex
    stream = f"oaf.test.lim01.recon.{unique}"
    agent = _CountingAgent(bus, registry, stream, consumer="consumer-a")

    record = await registry.create(
        "lim01-reconstruction",
        datetime.now(timezone.utc),
        {"u": unique},
    )
    event = _make_event(UUID(str(record.correlation_id)))

    terminal_key = f"oaf:terminal:{stream}:{agent.group}:{event.event_id}"
    terminal_msg_key = f"oaf:terminal-message:{stream}:{agent.group}:{event.event_id}"
    step_key = (
        f"oaf:workflow:step:{event.correlation_id}:"
        f"{agent.name}:{event.event_id}"
    )

    try:
        # First delivery — full processing, terminal markers created
        message_id_1 = await bus.publish(stream, event)
        async for mid, _ in bus.subscribe(
            stream=stream, group=agent.group,
            consumer=agent.consumer, block_ms=200,
        ):
            assert mid == message_id_1
            break
        await agent.process_message(message_id_1, event)
        assert agent.calls == 1
        assert await bus.get_terminal_state(stream, agent.group, event.event_id) == "committed"

        # Simulate partial Redis data loss: delete terminal markers, step survives
        deleted = await bus.redis.delete(terminal_key, terminal_msg_key)
        assert deleted == 2
        assert await bus.get_terminal_state(stream, agent.group, event.event_id) is None

        # Second delivery — same event content, new Redis message_id
        message_id_2 = await bus.publish(stream, event)
        async for mid, _ in bus.subscribe(
            stream=stream, group=agent.group,
            consumer=agent.consumer, block_ms=200,
        ):
            assert mid == message_id_2
            break

        await agent.process_message(message_id_2, event)

        # Handler must NOT be called again — reconstruction, not reprocessing
        assert agent.calls == 1

        # Second message must be ACKed
        pending = await bus.redis.xpending(stream, agent.group)
        assert pending["pending"] == 0

        # Terminal marker must be reconstructed
        assert await bus.get_terminal_state(stream, agent.group, event.event_id) == "committed"

    finally:
        await bus.redis.delete(stream, terminal_key, terminal_msg_key, step_key)
        await bus.redis.delete(f"oaf:correlation:{record.correlation_id}")
        await bus.close()


# ---------------------------------------------------------------------------
# Unit tests (mocks): edge cases on claim.status == "completed" branch
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ambiguous_completion_raises_conflict():
    """step=completed, terminal=None, event_id mismatch → quarantine."""
    agent = _mock_agent()
    event = _make_event(uuid4())
    fp = hashlib.sha256(event.model_dump_json().encode()).hexdigest()

    agent.event_bus.heartbeat = AsyncMock(return_value=True)
    # First terminal check: None (no early exit at top)
    # Second terminal check (inside completed branch): None
    agent.event_bus.get_terminal_state = AsyncMock(side_effect=[None, None])
    agent.event_bus.get_attempt_count = AsyncMock(return_value=0)
    agent.event_bus.begin_attempt = AsyncMock(return_value=1)
    agent.step_registry.claim = AsyncMock(return_value=StepClaim(status="completed"))
    agent.step_registry.get = AsyncMock(return_value={
        "status": "completed",
        "fingerprint": fp,
        "result": {"event_id": str(uuid4())},  # different event_id — mismatch
    })

    with pytest.raises(StepConflict, match="OAF_AMBIGUOUS_COMPLETION"):
        await agent.process_message("1-0", event)
    assert agent.calls == 0


@pytest.mark.asyncio
async def test_dead_lettered_conflicts_with_completed_step():
    """step=completed, terminal=dead_lettered, event_id matches → conflict."""
    agent = _mock_agent()
    event = _make_event(uuid4())
    fp = hashlib.sha256(event.model_dump_json().encode()).hexdigest()

    agent.event_bus.heartbeat = AsyncMock(return_value=True)
    agent.event_bus.get_terminal_state = AsyncMock(side_effect=[None, "dead_lettered"])
    agent.event_bus.get_attempt_count = AsyncMock(return_value=0)
    agent.event_bus.begin_attempt = AsyncMock(return_value=1)
    agent.step_registry.claim = AsyncMock(return_value=StepClaim(status="completed"))
    agent.step_registry.get = AsyncMock(return_value={
        "status": "completed",
        "fingerprint": fp,
        "result": {"event_id": str(event.event_id)},
    })

    with pytest.raises(StepConflict, match="dead-lettered"):
        await agent.process_message("1-0", event)
    assert agent.calls == 0


@pytest.mark.asyncio
async def test_reconstruction_concurrent_already_committed_falls_through():
    """OAF_ALREADY_COMMITTED during reconstruction → fall through to reconcile."""
    from redis.exceptions import ResponseError

    agent = _mock_agent()
    event = _make_event(uuid4())
    fp = hashlib.sha256(event.model_dump_json().encode()).hexdigest()

    agent.event_bus.heartbeat = AsyncMock(return_value=True)
    agent.event_bus.get_terminal_state = AsyncMock(side_effect=[None, None])
    agent.event_bus.get_attempt_count = AsyncMock(return_value=0)
    agent.event_bus.begin_attempt = AsyncMock(return_value=1)
    agent.event_bus.reconcile_terminal_pending = AsyncMock()
    agent.event_bus.reconstruct_committed_terminal = AsyncMock(
        side_effect=ResponseError("OAF_ALREADY_COMMITTED")
    )
    agent.step_registry.claim = AsyncMock(return_value=StepClaim(status="completed"))
    agent.step_registry.get = AsyncMock(return_value={
        "status": "completed",
        "fingerprint": fp,
        "result": {"event_id": str(event.event_id)},
    })

    await agent.process_message("1-0", event)

    agent.event_bus.reconstruct_committed_terminal.assert_awaited_once()
    agent.event_bus.reconcile_terminal_pending.assert_awaited_once()
    assert agent.calls == 0
