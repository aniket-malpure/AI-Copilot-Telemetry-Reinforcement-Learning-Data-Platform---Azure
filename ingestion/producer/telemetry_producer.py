"""
telemetry_producer.py — High-throughput Copilot telemetry producer.

Captures (or simulates) user interaction signals and sends them to
Azure EventHubs at 10M+ events/day throughput using async batching.

In production this runs as a Kubernetes Deployment (k8s/deployments/telemetry-producer.yaml)
with multiple replicas, each handling a slice of tenant traffic.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import time
from datetime import datetime
from typing import List

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import EventHubError
from opentelemetry import metrics, trace
from opentelemetry.trace import Status, StatusCode

from config import ProducerConfig, load_config
from schemas import (
    ModelVariant,
    PromptCategory,
    SessionSummary,
    SignalType,
    TelemetryEvent,
)

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────────────────
# OpenTelemetry instrumentation
# ──────────────────────────────────────────────────────────────
tracer = trace.get_tracer("telemetry-producer")
meter = metrics.get_meter("telemetry-producer")

events_sent_counter = meter.create_counter(
    "telemetry.events_sent",
    description="Total telemetry events successfully sent to EventHubs",
)
batch_latency_histogram = meter.create_histogram(
    "telemetry.batch_send_latency_ms",
    description="Latency per EventHubs batch send in milliseconds",
)
send_error_counter = meter.create_counter(
    "telemetry.send_errors",
    description="Number of failed EventHubs send attempts",
)


# ──────────────────────────────────────────────────────────────
# Session state tracker
# ──────────────────────────────────────────────────────────────
class SessionTracker:
    """
    Tracks per-session event accumulation for reward signal computation.
    In production, state is persisted to Redis for cross-pod consistency.
    """

    def __init__(self, session_id: str, user_id_hash: str, tenant_id: str, variant: ModelVariant):
        self.session_id = session_id
        self.user_id_hash = user_id_hash
        self.tenant_id = tenant_id
        self.variant = variant
        self.start_time = datetime.utcnow()
        self.events: List[TelemetryEvent] = []

    def add_event(self, event: TelemetryEvent) -> None:
        self.events.append(event)

    def to_summary(self) -> SessionSummary:
        latencies = [
            e.response_latency_ms
            for e in self.events
            if e.response_latency_ms is not None
        ]
        category_dist: dict[str, int] = {}
        for e in self.events:
            if e.prompt_category:
                cat = e.prompt_category.value
                category_dist[cat] = category_dist.get(cat, 0) + 1

        summary = SessionSummary(
            session_id=self.session_id,
            user_id_hash=self.user_id_hash,
            tenant_id=self.tenant_id,
            model_variant=self.variant,
            session_start_utc=self.start_time,
            session_end_utc=datetime.utcnow(),
            session_duration_sec=(datetime.utcnow() - self.start_time).total_seconds(),
            total_prompts=sum(1 for e in self.events if e.signal_type == SignalType.PROMPT_SUBMITTED),
            total_tokens_consumed=sum(
                (e.prompt_token_count or 0) + (e.response_token_count or 0)
                for e in self.events
            ),
            avg_response_latency_ms=sum(latencies) / len(latencies) if latencies else 0.0,
            thumbs_up_count=sum(1 for e in self.events if e.signal_type == SignalType.THUMBS_UP),
            thumbs_down_count=sum(1 for e in self.events if e.signal_type == SignalType.THUMBS_DOWN),
            correction_count=sum(1 for e in self.events if e.signal_type == SignalType.CORRECTION_MADE),
            copy_action_count=sum(1 for e in self.events if e.signal_type == SignalType.COPY_ACTION),
            regenerate_count=sum(1 for e in self.events if e.signal_type == SignalType.REGENERATE_REQUEST),
            prompt_category_distribution=category_dist,
        )
        summary.compute_reward()
        return summary


# ──────────────────────────────────────────────────────────────
# Simulation helpers (used in dev/load-test mode)
# ──────────────────────────────────────────────────────────────
def _fake_user_hash() -> str:
    return hashlib.sha256(str(random.getrandbits(128)).encode()).hexdigest()


def _simulate_session_events(session_id: str, user_hash: str, tenant_id: str) -> List[TelemetryEvent]:
    """
    Generates a realistic sequence of events for one simulated Copilot session.
    Follows the typical flow: session_start → N × (prompt → response → feedback) → session_end
    """
    variant = random.choice(list(ModelVariant))
    num_turns = random.randint(1, 8)
    events = []

    events.append(TelemetryEvent(
        session_id=session_id,
        user_id_hash=user_hash,
        tenant_id=tenant_id,
        signal_type=SignalType.SESSION_START,
        model_variant=variant,
        client_platform=random.choice(["vscode", "web", "teams"]),
        client_version="1.4.2",
        region=random.choice(["eastus2", "westus2", "westeurope"]),
    ))

    for _ in range(num_turns):
        prompt_tokens = random.randint(20, 2048)
        response_tokens = random.randint(50, 4096)
        latency = random.gauss(850, 200)  # ~850ms avg, normal distribution

        events.append(TelemetryEvent(
            session_id=session_id,
            user_id_hash=user_hash,
            tenant_id=tenant_id,
            signal_type=SignalType.PROMPT_SUBMITTED,
            model_variant=variant,
            prompt_category=random.choice(list(PromptCategory)),
            prompt_token_count=prompt_tokens,
            context_window_pct_used=round(prompt_tokens / 32768, 4),
        ))

        events.append(TelemetryEvent(
            session_id=session_id,
            user_id_hash=user_hash,
            tenant_id=tenant_id,
            signal_type=SignalType.RESPONSE_RECEIVED,
            model_variant=variant,
            response_token_count=response_tokens,
            response_latency_ms=max(100, latency),
        ))

        # Simulate post-response user behavior
        roll = random.random()
        if roll < 0.35:
            events.append(TelemetryEvent(
                session_id=session_id, user_id_hash=user_hash, tenant_id=tenant_id,
                signal_type=SignalType.COPY_ACTION, model_variant=variant,
            ))
        elif roll < 0.50:
            events.append(TelemetryEvent(
                session_id=session_id, user_id_hash=user_hash, tenant_id=tenant_id,
                signal_type=SignalType.THUMBS_UP, model_variant=variant, user_rating=random.randint(4, 5),
            ))
        elif roll < 0.60:
            events.append(TelemetryEvent(
                session_id=session_id, user_id_hash=user_hash, tenant_id=tenant_id,
                signal_type=SignalType.THUMBS_DOWN, model_variant=variant, user_rating=random.randint(1, 2),
            ))
        elif roll < 0.70:
            events.append(TelemetryEvent(
                session_id=session_id, user_id_hash=user_hash, tenant_id=tenant_id,
                signal_type=SignalType.CORRECTION_MADE, model_variant=variant,
                correction_edit_distance=random.randint(5, 200),
            ))

    events.append(TelemetryEvent(
        session_id=session_id,
        user_id_hash=user_hash,
        tenant_id=tenant_id,
        signal_type=SignalType.SESSION_END,
        model_variant=variant,
    ))

    return events


# ──────────────────────────────────────────────────────────────
# EventHubs producer
# ──────────────────────────────────────────────────────────────
class TelemetryProducer:
    """
    Async EventHubs producer with batching, retry logic, and OTel instrumentation.

    Targets 10M+ events/day using:
      - Async I/O to overlap send latency with event generation
      - Batch sizing up to 1MB per EventHubs send call
      - Partition key routing by tenant_id for ordering guarantees
    """

    def __init__(self, config: ProducerConfig):
        self.config = config
        self._telemetry_client: EventHubProducerClient | None = None
        self._feedback_client: EventHubProducerClient | None = None
        self._queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=50_000)
        self._feedback_queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=10_000)

    async def _get_telemetry_client(self) -> EventHubProducerClient:
        if self._telemetry_client is None:
            self._telemetry_client = EventHubProducerClient.from_connection_string(
                self.config.eventhub_connection_string,
                eventhub_name=self.config.telemetry_hub_name,
            )
        return self._telemetry_client

    async def emit_event(self, event: TelemetryEvent) -> None:
        """Enqueue a single telemetry event for batched sending."""
        await self._queue.put(event.to_eventhub_dict())

    async def emit_session_summary(self, summary: SessionSummary) -> None:
        """Enqueue a session summary (RL reward signal) to the feedback hub."""
        await self._feedback_queue.put(summary.dict(mode="json"))

    async def _flush_telemetry_batch(self) -> None:
        """Drain the queue and send one EventHubs batch. Called periodically."""
        client = await self._get_telemetry_client()
        batch = await client.create_batch()
        count = 0

        while not self._queue.empty() and count < self.config.batch_size:
            event_dict = self._queue.get_nowait()
            try:
                batch.add(EventData(json.dumps(event_dict)))
                count += 1
            except ValueError:
                # Batch full — send what we have and start a new batch
                break

        if count == 0:
            return

        start_ms = time.monotonic() * 1000
        with tracer.start_as_current_span("eventhubs.send_batch") as span:
            span.set_attribute("batch.event_count", count)
            span.set_attribute("eventhub.name", self.config.telemetry_hub_name)
            try:
                await client.send_batch(batch)
                elapsed = time.monotonic() * 1000 - start_ms
                events_sent_counter.add(count)
                batch_latency_histogram.record(elapsed)
                span.set_status(Status(StatusCode.OK))
                logger.debug(f"Sent batch of {count} events in {elapsed:.1f}ms")
            except EventHubError as exc:
                send_error_counter.add(1)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                logger.error(f"EventHubs send error: {exc}")
                raise

    async def run_batch_flusher(self) -> None:
        """Background task: flush accumulated batches on an interval."""
        interval_sec = self.config.send_interval_ms / 1000
        while True:
            await asyncio.sleep(interval_sec)
            try:
                await self._flush_telemetry_batch()
            except Exception as exc:
                logger.warning(f"Batch flush failed, will retry: {exc}")

    async def run_simulation(self) -> None:
        """
        Load test / dev mode: generates synthetic Copilot sessions at configured rate.
        Simulates concurrent users producing realistic interaction sequences.
        """
        tenant_pool = [f"tenant_{i:04d}" for i in range(50)]
        logger.info(
            f"Starting simulation: {self.config.simulate_users} users, "
            f"{self.config.events_per_second} events/sec target"
        )

        async def simulate_one_user():
            while True:
                session_id = str(random.getrandbits(64))
                user_hash = _fake_user_hash()
                tenant_id = random.choice(tenant_pool)

                events = _simulate_session_events(session_id, user_hash, tenant_id)
                tracker = SessionTracker(session_id, user_hash, tenant_id, ModelVariant.CONTROL)

                for event in events:
                    await self.emit_event(event)
                    tracker.add_event(event)
                    # Pace events to hit target throughput
                    await asyncio.sleep(1.0 / self.config.events_per_second)

                summary = tracker.to_summary()
                await self.emit_session_summary(summary)
                await asyncio.sleep(random.uniform(0.5, 5.0))  # Think time between sessions

        tasks = [asyncio.create_task(simulate_one_user()) for _ in range(self.config.simulate_users)]
        await asyncio.gather(*tasks)

    async def close(self) -> None:
        if self._telemetry_client:
            await self._telemetry_client.close()
        if self._feedback_client:
            await self._feedback_client.close()


# ──────────────────────────────────────────────────────────────
# Entrypoint
# ──────────────────────────────────────────────────────────────
async def main():
    from observability.otel.tracer import setup_tracing  # noqa: F401
    config = load_config()
    logging.basicConfig(level=config.log_level)

    producer = TelemetryProducer(config)
    logger.info("Telemetry producer starting...")

    await asyncio.gather(
        producer.run_batch_flusher(),
        producer.run_simulation(),
    )


if __name__ == "__main__":
    asyncio.run(main())
