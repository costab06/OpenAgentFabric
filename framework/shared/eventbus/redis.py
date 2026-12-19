
from collections.abc import AsyncIterator, Sequence
from uuid import UUID
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from shared.workflow.registry import StepCommit

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from shared.eventbus.base import EventBus
from shared.eventbus.events import EventEnvelope
from datetime import datetime, timezone
from shared.eventbus.pending import PendingMessage



ATOMIC_COMMIT_SCRIPT = """
local stream = KEYS[1]
local terminal_key = KEYS[2]
local attempt_key = KEYS[3]
local step_key = KEYS[4]
local completion_key = KEYS[5]
local terminal_message_key = KEYS[6]

local group = ARGV[1]
local message_id = ARGV[2]
local expected_event_id = ARGV[3]
local ttl_seconds = tonumber(ARGV[4])
local event_count = tonumber(ARGV[5])

-- Downstream events occupy ARGV[6] through ARGV[5 + event_count].
-- The optional consumer follows the downstream events.
local expected_consumer = ARGV[6 + event_count] or ''
local step_token = ARGV[7 + event_count] or ''
local step_fingerprint = ARGV[8 + event_count] or ''
local step_result = ARGV[9 + event_count] or ''
local step_enabled = step_key ~= ''
local completion_type = ARGV[10 + event_count] or ''
local completion_json = nil


-- Enforce mutually exclusive terminal states.
local terminal_state = redis.call('GET', terminal_key)

if terminal_state == 'committed' then
    local original_message = redis.call('GET', terminal_message_key)
    if original_message and original_message ~= message_id then
        -- A different message_id delivered the same event_id. Verify content
        -- identity from the stream and ACK this delivery if it matches.
        local source2 = redis.call('XRANGE', stream, message_id, message_id)
        if #source2 == 1 then
            local serialized2 = nil
            for i = 1, #source2[1][2], 2 do
                if source2[1][2][i] == 'event' then serialized2 = source2[1][2][i+1] break end
            end
            if serialized2 then
                local ok2, ev2 = pcall(cjson.decode, serialized2)
                if ok2 and type(ev2) == 'table' and ev2.event_id == expected_event_id then
                    -- Verified duplicate delivery of a committed event.
                    if expected_consumer ~= '' then
                        local pending2 = redis.call('XPENDING', stream, group, message_id, message_id, 1)
                        if #pending2 == 1 and pending2[1][2] == expected_consumer then
                            redis.call('XACK', stream, group, message_id)
                            redis.call('DEL', KEYS[3])
                        end
                    else
                        redis.call('XACK', stream, group, message_id)
                        redis.call('DEL', KEYS[3])
                    end
                    return 0
                end
            end
        end
        return redis.error_reply('OAF_TERMINAL_MESSAGE_ID_MISMATCH')
    end
    return 0
end

if terminal_state == 'dead_lettered' then
    return redis.error_reply('OAF_ALREADY_DEAD_LETTERED')
end

-- Verify that the source message exists.
local source = redis.call(
    'XRANGE', stream, message_id, message_id
)

if #source ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_FOUND')
end

-- Verify that the source is pending in this consumer group.
local pending = redis.call(
    'XPENDING', stream, group, message_id, message_id, 1
)

if #pending ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_PENDING')
end

-- Verify ownership when a consumer name is supplied.
if expected_consumer ~= '' and pending[1][2] ~= expected_consumer then
    return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
end

-- Extract the serialized source event.
local fields = source[1][2]
local serialized_source = nil

for i = 1, #fields, 2 do
    if fields[i] == 'event' then
        serialized_source = fields[i + 1]
        break
    end
end

if not serialized_source then
    return redis.error_reply('OAF_SOURCE_EVENT_MISSING')
end

-- Validate source JSON and event identity.
local ok, decoded = pcall(cjson.decode, serialized_source)

if not ok or type(decoded) ~= 'table' then
    return redis.error_reply('OAF_INVALID_SOURCE_JSON')
end

if decoded.event_id ~= expected_event_id then
    return redis.error_reply('OAF_SOURCE_EVENT_ID_MISMATCH')
end

-- Validate every downstream event before performing writes.
for i = 1, event_count do
    local payload = ARGV[5 + i]
    local valid, downstream = pcall(cjson.decode, payload)

    if not valid or type(downstream) ~= 'table' then
        return redis.error_reply('OAF_INVALID_DOWNSTREAM_JSON')
    end

    if downstream.correlation_id ~= decoded.correlation_id then
        return redis.error_reply('OAF_CORRELATION_ID_MISMATCH')
    end

    if downstream.causation_id ~= decoded.event_id then
        return redis.error_reply('OAF_CAUSATION_ID_MISMATCH')
    end
end

-- Optionally select exactly one downstream completion event for indexing.
-- Validate before any writes; the index and stream append share one Lua execution.
if completion_key ~= '' then
    if completion_type == '' then
        return redis.error_reply('OAF_COMPLETION_TYPE_MISSING')
    end
    for i = 1, event_count do
        local payload = ARGV[5 + i]
        local downstream = cjson.decode(payload)
        if downstream.event_type == completion_type then
            if completion_json then
                return redis.error_reply('OAF_MULTIPLE_COMPLETION_EVENTS')
            end
            completion_json = payload
        end
    end
    if not completion_json then
        return redis.error_reply('OAF_COMPLETION_EVENT_MISSING')
    end
    local existing = redis.call('GET', completion_key)
    if existing and existing ~= completion_json then
        return redis.error_reply('OAF_COMPLETION_CONFLICT')
    end
end

-- Check the step fence BEFORE any writes. The same Lua invocation
-- finalizes the step and commits downstream events.
if step_enabled then
    if step_fingerprint == '' or step_result == '' then
        return redis.error_reply('OAF_STEP_ARGUMENTS_MISSING')
    end
    if redis.call('HGET', step_key, 'fingerprint') ~= step_fingerprint then
        return redis.error_reply('OAF_STEP_FINGERPRINT_MISMATCH')
    end
    if redis.call('HGET', step_key, 'status') == 'completed' then
        -- Replay of an already completed logical step: acknowledge this
        -- source delivery without emitting downstream events again.
        if event_count ~= 0 then
            return redis.error_reply('OAF_COMPLETED_STEP_REQUIRES_EMPTY_OUTPUT')
        end
        redis.call('XACK', stream, group, message_id)
        redis.call('SET', terminal_key, 'committed')
        redis.call('SET', terminal_message_key, message_id)
        redis.call('DEL', attempt_key)
        return 0
    end
    if redis.call('HGET', step_key, 'status') ~= 'running'
       or redis.call('HGET', step_key, 'token') ~= step_token then
        return redis.error_reply('OAF_STEP_OWNERSHIP_LOST')
    end
    -- Step lease expiry is checked against Redis time. A lease must
    -- be renewed by the worker during long-running operations.
    local time = redis.call('TIME')
    local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
    local lease_until = tonumber(redis.call('HGET', step_key, 'lease_until') or '0')
    if lease_until <= now_ms then
        return redis.error_reply('OAF_STEP_LEASE_EXPIRED')
    end
    local valid_result = pcall(cjson.decode, step_result)
    if not valid_result then
        return redis.error_reply('OAF_INVALID_STEP_RESULT')
    end
end

-- Publish downstream events.
for i = 1, event_count do
    redis.call(
        'XADD', stream, '*', 'event', ARGV[5 + i]
    )
end

-- The completion index is written atomically with event publication.
if completion_json then
    redis.call('SET', completion_key, completion_json)
end

-- Acknowledge the source event.
redis.call('XACK', stream, group, message_id)
if step_enabled then
    redis.call('HSET', step_key, 'status', 'completed', 'result', step_result)
    redis.call('HDEL', step_key, 'lease_until', 'token')
end
-- Workflow terminal markers must survive indefinite replay.
redis.call('SET', terminal_key, 'committed')
redis.call('SET', terminal_message_key, message_id)
redis.call('DEL', attempt_key)
return 1
"""



ATOMIC_DEAD_LETTER_SCRIPT = """
local source_stream = KEYS[1]
local dlq_stream = KEYS[2]
local terminal_key = KEYS[3]
local attempt_key = KEYS[4]
local terminal_message_key = KEYS[5]

local group = ARGV[1]
local message_id = ARGV[2]
local expected_event_id = ARGV[3]
local error_message = ARGV[4]
local attempts = tonumber(ARGV[5])
local agent = ARGV[6]
local timestamp = ARGV[7]
local ttl_seconds = tonumber(ARGV[8])

-- Optional consumer is the final argument.
local expected_consumer = ARGV[9] or ''

-- Enforce mutually exclusive terminal states.
local terminal_state = redis.call('GET', terminal_key)

if terminal_state == 'dead_lettered' then
    local original_message = redis.call('GET', terminal_message_key)
    if original_message and original_message ~= message_id then
        return redis.error_reply('OAF_TERMINAL_MESSAGE_ID_MISMATCH')
    end
    return 0
end

if terminal_state == 'committed' then
    return redis.error_reply('OAF_ALREADY_COMMITTED')
end

-- Verify that the source message exists.
local source = redis.call(
    'XRANGE', source_stream, message_id, message_id
)

if #source ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_FOUND')
end

-- Verify that the source is pending in this consumer group.
local pending = redis.call(
    'XPENDING', source_stream, group, message_id, message_id, 1
)

if #pending ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_PENDING')
end

-- Verify ownership when a consumer name is supplied.
if expected_consumer ~= '' and pending[1][2] ~= expected_consumer then
    return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
end

-- Extract the serialized source event.
local fields = source[1][2]
local serialized_event = nil

for i = 1, #fields, 2 do
    if fields[i] == 'event' then
        serialized_event = fields[i + 1]
        break
    end
end

if not serialized_event then
    return redis.error_reply('OAF_SOURCE_EVENT_MISSING')
end

-- Validate source JSON and event identity.
local ok, decoded = pcall(cjson.decode, serialized_event)

if not ok or type(decoded) ~= 'table' then
    return redis.error_reply('OAF_INVALID_SOURCE_JSON')
end

if decoded.event_id ~= expected_event_id then
    return redis.error_reply('OAF_SOURCE_EVENT_ID_MISMATCH')
end

-- Write the original event and failure metadata to the DLQ.
redis.call(
    'XADD', dlq_stream, '*',
    'event', serialized_event,
    'source_stream', source_stream,
    'source_group', group,
    'source_message_id', message_id,
    'error', error_message,
    'attempts', attempts,
    'agent', agent,
    'failed_at', timestamp
)

-- Acknowledge the original event.
redis.call('XACK', source_stream, group, message_id)
redis.call('SET', terminal_key, 'dead_lettered', 'EX', ttl_seconds)
redis.call('SET', terminal_message_key, message_id, 'EX', ttl_seconds)
redis.call('DEL', attempt_key)
return 1
"""



BEGIN_ATTEMPT_SCRIPT = """
local stream = KEYS[1]
local attempt_key = KEYS[2]

local group = ARGV[1]
local message_id = ARGV[2]
local expected_consumer = ARGV[3]
local ttl_seconds = tonumber(ARGV[4])

-- The message must still be pending.
local pending = redis.call(
    'XPENDING', stream, group, message_id, message_id, 1
)

if #pending ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_PENDING')
end

-- Only the current owner may start a processing attempt.
if pending[1][2] ~= expected_consumer then
    return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
end

-- Increment the count atomically.
local attempts = redis.call('INCR', attempt_key)

-- Refresh the attempt-state retention period.
redis.call('EXPIRE', attempt_key, ttl_seconds)

return attempts
"""


HEARTBEAT_SCRIPT = """
local stream = KEYS[1]

local group = ARGV[1]
local message_id = ARGV[2]
local consumer = ARGV[3]

local pending = redis.call(
    'XPENDING', stream, group, message_id, message_id, 1
)

if #pending ~= 1 then
    return 0
end

if pending[1][2] ~= consumer then
    return 0
end

-- Refresh the idle timer without changing ownership.
-- JUSTID prevents incrementing the delivery counter.
local claimed = redis.call(
    'XCLAIM',
    stream,
    group,
    consumer,
    0,
    message_id,
    'JUSTID'
)

if #claimed ~= 1 then
    return 0
end

return 1
"""


RECONCILE_TERMINAL_PENDING_SCRIPT = """
local stream = KEYS[1]
local terminal_key = KEYS[2]
local attempt_key = KEYS[3]
local terminal_message_key = KEYS[4]
local group = ARGV[1]
local message_id = ARGV[2]
local expected_event_id = ARGV[3]
local expected_consumer = ARGV[4]

local terminal = redis.call('GET', terminal_key)
if terminal ~= 'committed' and terminal ~= 'dead_lettered' then
    return redis.error_reply('OAF_NOT_TERMINAL')
end
local terminal_message = redis.call('GET', terminal_message_key)
if not terminal_message then
    return redis.error_reply('OAF_TERMINAL_MESSAGE_ID_MISSING')
end
if terminal_message ~= message_id then
    -- A different message_id delivered the original commit. Verify that
    -- this delivery carries the same event identity before ACKing.
    local src = redis.call('XRANGE', stream, message_id, message_id)
    if #src ~= 1 then
        return redis.error_reply('OAF_SOURCE_NOT_FOUND')
    end
    local ser = nil
    for i = 1, #src[1][2], 2 do
        if src[1][2][i] == 'event' then ser = src[1][2][i+1] break end
    end
    if not ser then
        return redis.error_reply('OAF_SOURCE_EVENT_MISSING')
    end
    local ok, ev = pcall(cjson.decode, ser)
    if not ok or type(ev) ~= 'table' or ev.event_id ~= expected_event_id then
        return redis.error_reply('OAF_TERMINAL_MESSAGE_ID_MISMATCH')
    end
    -- Verified duplicate: same event_id, different Redis delivery.
    local pending_dup = redis.call('XPENDING', stream, group, message_id, message_id, 1)
    if #pending_dup ~= 1 then return 0 end
    if pending_dup[1][2] ~= expected_consumer then
        return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
    end
    redis.call('XACK', stream, group, message_id)
    redis.call('DEL', attempt_key)
    return 1
end
local pending = redis.call('XPENDING', stream, group, message_id, message_id, 1)
if #pending ~= 1 then
    return 0
end
if pending[1][2] ~= expected_consumer then
    return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
end
local source = redis.call('XRANGE', stream, message_id, message_id)
if #source ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_FOUND')
end
local serialized = nil
for i = 1, #source[1][2], 2 do
    if source[1][2][i] == 'event' then
        serialized = source[1][2][i+1]
        break
    end
end
if not serialized then
    return redis.error_reply('OAF_SOURCE_EVENT_MISSING')
end
local ok, event = pcall(cjson.decode, serialized)
if not ok or type(event) ~= 'table' or event.event_id ~= expected_event_id then
    return redis.error_reply('OAF_SOURCE_EVENT_ID_MISMATCH')
end
redis.call('XACK', stream, group, message_id)
redis.call('DEL', attempt_key)
return 1
"""


RECONSTRUCT_COMMITTED_SCRIPT = """
-- Reconstruct terminal markers when a completed step record establishes prior
-- completion but the terminal key is absent (e.g. after partial Redis data loss).
--
-- Evidence requirement: the caller must verify that the step record status is
-- 'completed' and that result.event_id matches the source event before invoking.
-- This script performs a final atomic check: source event must still be pending
-- under the expected consumer so that ownership is confirmed and the XACK is
-- attributed to this delivery.
--
-- Returns 1 on successful reconstruction and ACK.
-- Returns OAF_ALREADY_DEAD_LETTERED if the event was dead-lettered.
-- Returns OAF_SOURCE_NOT_PENDING / OAF_CONSUMER_OWNERSHIP_MISMATCH if the
-- message is no longer pending or owned by this consumer.
-- Returns OAF_SOURCE_NOT_FOUND / OAF_SOURCE_EVENT_ID_MISMATCH if the stream
-- entry is absent or carries a different event_id.

local stream = KEYS[1]
local terminal_key = KEYS[2]
local terminal_message_key = KEYS[3]
local attempt_key = KEYS[4]
local group = ARGV[1]
local message_id = ARGV[2]
local expected_event_id = ARGV[3]
local expected_consumer = ARGV[4]

local terminal = redis.call('GET', terminal_key)
if terminal == 'dead_lettered' then
    return redis.error_reply('OAF_ALREADY_DEAD_LETTERED')
end
if terminal == 'committed' then
    -- Reconstructed by a concurrent recovery path; signal the caller.
    return redis.error_reply('OAF_ALREADY_COMMITTED')
end

-- Verify pending ownership.
local pending = redis.call('XPENDING', stream, group, message_id, message_id, 1)
if #pending ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_PENDING')
end
if expected_consumer ~= '' and pending[1][2] ~= expected_consumer then
    return redis.error_reply('OAF_CONSUMER_OWNERSHIP_MISMATCH')
end

-- Verify source event identity.
local source = redis.call('XRANGE', stream, message_id, message_id)
if #source ~= 1 then
    return redis.error_reply('OAF_SOURCE_NOT_FOUND')
end
local serialized = nil
for i = 1, #source[1][2], 2 do
    if source[1][2][i] == 'event' then serialized = source[1][2][i+1] break end
end
if not serialized then
    return redis.error_reply('OAF_SOURCE_EVENT_MISSING')
end
local ok, event = pcall(cjson.decode, serialized)
if not ok or type(event) ~= 'table' or event.event_id ~= expected_event_id then
    return redis.error_reply('OAF_SOURCE_EVENT_ID_MISMATCH')
end

-- Reconstruct terminal markers from step-record evidence and ACK.
redis.call('SET', terminal_key, 'committed')
redis.call('SET', terminal_message_key, message_id)
redis.call('XACK', stream, group, message_id)
redis.call('DEL', attempt_key)
return 1
"""


class RedisEventBus(EventBus):
    """
    Redis Streams implementation of the OpenAgentFabric event bus.

    Features:
      - Typed event publication
      - Consumer-group subscriptions
      - Message acknowledgement
      - Pending-message recovery
      - Atomic downstream publication and acknowledgement
      - Duplicate commit protection
    """

    DEFAULT_REDIS_URL = "redis://localhost:6379/0"
    DEFAULT_COMMIT_TTL = 86400

    def __init__(
        self,
        redis_url: str = DEFAULT_REDIS_URL,
    ):
        self.redis = Redis.from_url(
            redis_url,
            decode_responses=True,
            socket_timeout=10,
            socket_connect_timeout=5,
            health_check_interval=30,
        )

    async def publish(
        self,
        stream: str,
        event: EventEnvelope,
    ) -> str:
        """
        Publish an event to a Redis stream.

        Returns the Redis message ID.
        """
        message_id = await self.redis.xadd(
            stream,
            {"event": event.model_dump_json()},
        )

        return str(message_id)

    async def subscribe(
        self,
        stream: str,
        group: str,
        consumer: str,
        count: int = 10,
        block_ms: int = 5000,
    ) -> AsyncIterator[tuple[str, EventEnvelope]]:
        """
        Continuously consume new events from a Redis consumer group.

        Each agent type should use a distinct group.
        Multiple instances of the same agent can share a group.

        This method intentionally runs until cancelled or until the
        caller stops iterating.
        """
        await self._ensure_group(stream, group)

        while True:
            messages = await self.redis.xreadgroup(
                groupname=group,
                consumername=consumer,
                streams={stream: ">"},
                count=count,
                block=block_ms,
            )

            if not messages:
                continue

            for _, stream_messages in messages:
                for message_id, fields in stream_messages:
                    event = EventEnvelope.model_validate_json(
                        fields["event"]
                    )

                    yield str(message_id), event

    async def acknowledge(
        self,
        stream: str,
        group: str,
        message_id: str,
    ) -> None:
        """
        Acknowledge a successfully processed message.
        """
        await self.redis.xack(
            stream,
            group,
            message_id,
        )


    async def reclaim_pending(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_ms: int = 30_000,
        count: int = 100,
    ) -> list[tuple[str, EventEnvelope]]:
        """
        Compatibility method: reclaim one batch from the beginning.
        """
        _, messages = await self.reclaim_pending_batch(
            stream=stream,
            group=group,
            consumer=consumer,
            cursor="0-0",
            min_idle_ms=min_idle_ms,
            count=count,
        )
        return messages


    async def reclaim_pending_batch(
        self,
        stream: str,
        group: str,
        consumer: str,
        cursor: str = "0-0",
        min_idle_ms: int = 30_000,
        count: int = 100,
    ) -> tuple[str, list[tuple[str, EventEnvelope]]]:
        """
        Reclaim one batch of abandoned messages.

        Returns:
            (next_cursor, recovered_messages)

        A next_cursor of "0-0" indicates the end of the scan.
        """
        await self._ensure_group(stream, group)

        result = await self.redis.xautoclaim(
            name=stream,
            groupname=group,
            consumername=consumer,
            min_idle_time=min_idle_ms,
            start_id=cursor,
            count=count,
        )

        next_cursor = str(result[0])
        messages = result[1]

        recovered = [
            (
                str(message_id),
                EventEnvelope.model_validate_json(fields["event"]),
            )
            for message_id, fields in messages
        ]

        return next_cursor, recovered

    async def commit(
            self,
            stream: str,
            group: str,
            message_id: str,
            source_event_id: UUID,
            downstream_events: Sequence[EventEnvelope],
            step_commit: "StepCommit",
            consumer: str | None = None,
            completion_event_type: str | None = None,
    ) -> bool:
        """
        Validate and atomically commit an event-processing result.

        Returns True for a new commit and False for a duplicate.

        Raises redis.exceptions.ResponseError if the source
        message or downstream events fail validation.
        """
        terminal_key = (
            f"oaf:terminal:{stream}:{group}:{source_event_id}"
        )

        serialized_events = [
            event.model_dump_json()
            for event in downstream_events
        ]

        from shared.workflow.registry import StepRegistry
        step_key = StepRegistry.key(step_commit.correlation_id, step_commit.agent, step_commit.step)
        step_result = step_commit.encoded_result()

        if completion_event_type is not None and not completion_event_type:
            raise ValueError("completion_event_type must be nonempty")
        completion_key = (
            f"oaf:workflow:completion:{step_commit.correlation_id}:{completion_event_type}"
            if completion_event_type is not None else ""
        )
        result = await self.redis.eval(
            ATOMIC_COMMIT_SCRIPT,
            6,
            stream,
            terminal_key,
            self._attempt_key(stream, group, message_id),
            step_key,
            completion_key,
            self._terminal_message_key(stream, group, source_event_id),
            group,
            message_id,
            str(source_event_id),
            self.DEFAULT_COMMIT_TTL,
            len(serialized_events),
            *serialized_events,
            consumer or "",
            step_commit.token,
            step_commit.fingerprint,
            step_result,
            completion_event_type or "",
        )

        return bool(result)


    async def dead_letter(
            self,
            stream: str,
            group: str,
            message_id: str,
            source_event_id: UUID,
            error: str,
            attempts: int,
            agent: str,
            dlq_stream: str = "oaf.events.dlq",
            consumer: str | None = None,
    ) -> bool:
        """
        Atomically publish a failure record to the DLQ
        and acknowledge the original pending message.
        """
        if attempts < 1:
            raise ValueError("attempts must be positive")

        terminal_key = (
            f"oaf:terminal:{stream}:{group}:{source_event_id}"
        )

        timestamp = datetime.now(timezone.utc).isoformat()

        result = await self.redis.eval(
            ATOMIC_DEAD_LETTER_SCRIPT,
            5,
            stream,
            dlq_stream,
            terminal_key,
            self._attempt_key(stream, group, message_id),
            self._terminal_message_key(stream, group, source_event_id),
            group,
            message_id,
            str(source_event_id),
            error,
            attempts,
            agent,
            datetime.now(timezone.utc).isoformat(),
            self.DEFAULT_COMMIT_TTL,
            consumer or "",
        )

        return bool(result)

    @staticmethod
    def _attempt_key(
        stream: str,
        group: str,
        message_id: str,
    ) -> str:
        return f"oaf:attempts:{stream}:{group}:{message_id}"

    async def begin_attempt(
        self,
        stream: str,
        group: str,
        message_id: str,
        consumer: str,
    ) -> int:
        if not consumer:
            raise ValueError("consumer must not be empty")

        attempt_key = self._attempt_key(
            stream, group, message_id
        )

        result = await self.redis.eval(
            BEGIN_ATTEMPT_SCRIPT,
            2,
            stream,
            attempt_key,
            group,
            message_id,
            consumer,
            self.DEFAULT_COMMIT_TTL,
        )

        return int(result)

    async def get_attempt_count(
        self,
        stream: str,
        group: str,
        message_id: str,
    ) -> int:
        attempt_key = self._attempt_key(
            stream, group, message_id
        )

        value = await self.redis.get(attempt_key)
        return int(value) if value is not None else 0

    async def clear_attempts(
        self,
        stream: str,
        group: str,
        message_id: str,
    ) -> None:
        attempt_key = self._attempt_key(
            stream, group, message_id
        )

        await self.redis.delete(attempt_key)

    async def get_pending_message(
        self,
        stream: str,
        group: str,
        message_id: str,
    ) -> PendingMessage | None:
        """
        Retrieve one pending-message entry using XPENDING.

        Redis returns:
          message_id
          consumer
          time_since_delivered
          times_delivered
        """
        entries = await self.redis.xpending_range(
            name=stream,
            groupname=group,
            min=message_id,
            max=message_id,
            count=1,
        )

        if not entries:
            return None

        entry = entries[0]

        if str(entry["message_id"]) != message_id:
            return None

        return PendingMessage(
            message_id=str(entry["message_id"]),
            consumer=str(entry["consumer"]),
            delivery_count=int(entry["times_delivered"]),
            idle_ms=int(entry["time_since_delivered"]),
        )

    async def heartbeat(
        self,
        stream: str,
        group: str,
        message_id: str,
        consumer: str,
    ) -> bool:
        if not consumer:
            raise ValueError("consumer must not be empty")

        result = await self.redis.eval(
            HEARTBEAT_SCRIPT,
            1,
            stream,
            group,
            message_id,
            consumer,
        )

        return bool(result)

    async def health(self) -> bool:
        """
        Check whether Redis is reachable.
        """
        try:
            return bool(await self.redis.ping())
        except Exception:
            return False

    async def close(self) -> None:
        """
        Close the Redis connection pool.
        """
        await self.redis.aclose()

    @staticmethod
    def _terminal_message_key(stream: str, group: str, source_event_id) -> str:
        return f"oaf:terminal-message:{stream}:{group}:{source_event_id}"

    async def reconcile_terminal_pending(
        self,
        stream: str,
        group: str,
        message_id: str,
        source_event_id,
        consumer: str,
    ) -> bool:
        """ACK stale PEL entry only if terminal marker, owner, and event match.

        This Lua operation is atomic; a stale worker cannot ACK a reclaimed
        delivery. It never republishes an event or creates a DLQ entry.
        """
        if not consumer:
            raise ValueError("consumer must not be empty")
        result = await self.redis.eval(
            RECONCILE_TERMINAL_PENDING_SCRIPT,
            4,
            stream,
            f"oaf:terminal:{stream}:{group}:{source_event_id}",
            self._attempt_key(stream, group, message_id),
            self._terminal_message_key(stream, group, source_event_id),
            group,
            message_id,
            str(source_event_id),
            consumer,
        )
        return bool(result)

    async def reconstruct_committed_terminal(
        self,
        stream: str,
        group: str,
        message_id: str,
        source_event_id,
        consumer: str,
    ) -> bool:
        """Reconstruct terminal markers from step-record evidence after partial data loss.

        Called when a step record status is 'completed' but no terminal marker exists
        (e.g. partial Redis flush deleted the terminal key while the step record survived).
        The step record's presence is sufficient evidence of prior completion — both are
        written atomically by ATOMIC_COMMIT_SCRIPT.

        The script verifies pending ownership and source event_id before writing the
        terminal markers, so a concurrent recovery attempt from a different worker will
        fail safely (OAF_CONSUMER_OWNERSHIP_MISMATCH or OAF_ALREADY_COMMITTED).

        Returns True on successful reconstruction.
        Raises ResponseError for OAF_ALREADY_DEAD_LETTERED, OAF_SOURCE_NOT_PENDING,
        OAF_CONSUMER_OWNERSHIP_MISMATCH, OAF_SOURCE_NOT_FOUND, OAF_SOURCE_EVENT_ID_MISMATCH.
        Raises ResponseError for OAF_ALREADY_COMMITTED when a concurrent recovery path
        completed first — caller should fall through to reconcile_terminal_pending.
        """
        if not consumer:
            raise ValueError("consumer must not be empty")
        result = await self.redis.eval(
            RECONSTRUCT_COMMITTED_SCRIPT,
            4,
            stream,
            f"oaf:terminal:{stream}:{group}:{source_event_id}",
            self._terminal_message_key(stream, group, source_event_id),
            self._attempt_key(stream, group, message_id),
            group,
            message_id,
            str(source_event_id),
            consumer,
        )
        return bool(result)

    async def get_terminal_state(
        self,
        stream: str,
        group: str,
        source_event_id: str,
    ) -> str | None:
        key = (
            f"oaf:terminal:{stream}:{group}:"
            f"{source_event_id}"
        )

        value = await self.redis.get(key)

        if value is None:
            return None

        if isinstance(value, bytes):
            value = value.decode("utf-8")

        if value not in ("committed", "dead_lettered"):
            raise ValueError(
                f"Unexpected terminal state {value!r} "
                f"for {key}"
            )

        return value

    async def _ensure_group(
        self,
        stream: str,
        group: str,
    ) -> None:
        """
        Create a consumer group if it does not already exist.

        Starting at ID 0 ensures that a newly created group can
        consume events already present in the stream.
        """
        try:
            await self.redis.xgroup_create(
                name=stream,
                groupname=group,
                id="0",
                mkstream=True,
            )

        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
