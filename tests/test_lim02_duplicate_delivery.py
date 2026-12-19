"""LIM-02: verified duplicate delivery and content conflict detection.

Covers three scenarios:
  1. terminal=committed, same event_id, same fingerprint → reconcile normally
  2. terminal=committed, same event_id, different fingerprint → StepConflict(OAF_CONTENT_CONFLICT)
  3. Real Redis: republish same event (same content, new message_id) → ACKed via
     RECONCILE_TERMINAL_PENDING_SCRIPT verified-duplicate path (LIM-02 Lua fix)

Tests 1 and 2 use mocks. Test 3 uses real Redis (port 6380).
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
# Shared helpers
# ---------------------------------------------------------------------------

class _CountingAgent(BaseAgent):
    def __init__(self, bus, registry, stream="oaf.test.lim02", **kwargs):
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
            accession_number="0000320193-24-000888",
            company_name="Apple Inc.",
            filing_type="10-K",
            filing_date="2024-01-01",
            filing_url="https://www.sec.gov/lim02-test",
        ),
    )


def _mock_agent():
    return _CountingAgent(AsyncMock(), AsyncMock())


def _fingerprint(event) -> str:
    return hashlib.sha256(event.model_dump_json().encode()).hexdigest()


# ---------------------------------------------------------------------------
# Unit tests (mocks): Python-side fingerprint check in top terminal branch
# ---------------------------------------------------------------------------

def _setup_mock_in_terminal_committed_path(agent, event, stored_fingerprint):
    """Wire mock agent so process_message hits terminal=committed branch."""
    agent.event_bus.heartbeat = AsyncMock(return_value=True)
    agent.event_bus.get_terminal_state = AsyncMock(return_value="committed")
    agent.event_bus.reconcile_terminal_pending = AsyncMock()
    agent.step_registry.get = AsyncMock(return_value={
        "status": "completed",
        "fingerprint": stored_fingerprint,
        "result": {"event_id": str(event.event_id)},
    })


@pytest.mark.asyncio
async def test_matching_fingerprint_does_not_raise():
    """terminal=committed, same event, fingerprints match → reconcile normally."""
    agent = _mock_agent()
    event = _make_event(uuid4())
    fp = _fingerprint(event)
    _setup_mock_in_terminal_committed_path(agent, event, stored_fingerprint=fp)

    await agent.process_message("1-0", event)

    agent.event_bus.reconcile_terminal_pending.assert_awaited_once()
    assert agent.calls == 0


@pytest.mark.asyncio
async def test_content_conflict_raises_step_conflict():
    """terminal=committed, same event_id, different fingerprint → OAF_CONTENT_CONFLICT."""
    agent = _mock_agent()
    event = _make_event(uuid4())
    # Stored fingerprint is from a *different* payload with the same event_id
    different_fp = hashlib.sha256(b"entirely different content").hexdigest()
    _setup_mock_in_terminal_committed_path(agent, event, stored_fingerprint=different_fp)

    with pytest.raises(StepConflict, match="OAF_CONTENT_CONFLICT"):
        await agent.process_message("1-0", event)
    assert agent.calls == 0


@pytest.mark.asyncio
async def test_absent_stored_fingerprint_does_not_raise():
    """No stored fingerprint (legacy record) → no content check, reconcile normally."""
    agent = _mock_agent()
    event = _make_event(uuid4())
    agent.event_bus.heartbeat = AsyncMock(return_value=True)
    agent.event_bus.get_terminal_state = AsyncMock(return_value="committed")
    agent.event_bus.reconcile_terminal_pending = AsyncMock()
    agent.step_registry.get = AsyncMock(return_value={
        "status": "completed",
        # No "fingerprint" key — older record format
        "result": {"event_id": str(event.event_id)},
    })

    await agent.process_message("1-0", event)

    agent.event_bus.reconcile_terminal_pending.assert_awaited_once()
    assert agent.calls == 0


# ---------------------------------------------------------------------------
# Integration test: verified duplicate message_id via Lua script
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_verified_duplicate_message_id_acked():
    """Republish same event content under new message_id → ACKed, no re-processing.

    After a commit, the terminal_message_key holds the original message_id.
    If the event is re-published (same content, new Redis message_id), process_message
    detects terminal=committed and calls reconcile_terminal_pending with the new
    message_id. RECONCILE_TERMINAL_PENDING_SCRIPT detects the message_id mismatch,
    reads the event from the stream, verifies the event_id matches, and ACKs.
    """
    bus = RedisEventBus("redis://localhost:6380/0")
    registry = CorrelationRegistry(bus.redis)
    unique = uuid4().hex
    stream = f"oaf.test.lim02.dup.{unique}"
    agent = _CountingAgent(bus, registry, stream, consumer="consumer-a")

    record = await registry.create(
        "lim02-duplicate",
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

        # Confirm terminal_message_key holds message_id_1
        stored_msg = await bus.redis.get(terminal_msg_key)
        if isinstance(stored_msg, bytes):
            stored_msg = stored_msg.decode()
        assert stored_msg == message_id_1

        # Second delivery: same event content, new Redis message_id
        message_id_2 = await bus.publish(stream, event)
        assert message_id_2 != message_id_1
        async for mid, _ in bus.subscribe(
            stream=stream, group=agent.group,
            consumer=agent.consumer, block_ms=200,
        ):
            assert mid == message_id_2
            break

        await agent.process_message(message_id_2, event)

        # Handler must not fire again
        assert agent.calls == 1

        # Both messages must be ACKed (no pending entries)
        pending = await bus.redis.xpending(stream, agent.group)
        assert pending["pending"] == 0

    finally:
        await bus.redis.delete(stream, terminal_key, terminal_msg_key, step_key)
        await bus.redis.delete(f"oaf:correlation:{record.correlation_id}")
        await bus.close()
