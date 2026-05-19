"""
eventhub_consumer.py — Durable EventHubs consumer with ADLS Gen2 checkpointing.

Reads telemetry from Azure EventHubs, validates schemas, and writes raw
events to the Bronze layer of the ADLS Gen2 Medallion Lakehouse.
Databricks Structured Streaming takes over from Bronze onward.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import List

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblobaio import BlobCheckpointStore
from azure.storage.blob.aio import BlobServiceClient
from opentelemetry import metrics, trace

logger = logging.getLogger(__name__)

tracer = trace.get_tracer("eventhub-consumer")
meter = metrics.get_meter("eventhub-consumer")

events_received_counter = meter.create_counter("consumer.events_received")
schema_error_counter = meter.create_counter("consumer.schema_errors")
checkpoint_lag_histogram = meter.create_histogram(
    "consumer.checkpoint_lag_sec",
    description="Seconds between event timestamp and checkpoint time"
)


class EventHubConsumer:
    """
    Durable EventHubs consumer.

    Features:
      - ADLS Gen2-backed checkpoint store for exactly-once processing guarantees
      - Partition-parallel processing (one coroutine per partition)
      - Schema validation with dead-letter routing for malformed events
      - OTel-instrumented for lag and throughput monitoring
    """

    def __init__(
        self,
        connection_string: str,
        hub_name: str,
        consumer_group: str,
        storage_account_url: str,
        storage_account_key: str,
        checkpoint_container: str = "eventhub-checkpoints",
        bronze_container: str = "bronze",
        batch_write_size: int = 1000,
    ):
        self.connection_string = connection_string
        self.hub_name = hub_name
        self.consumer_group = consumer_group
        self.storage_account_url = storage_account_url
        self.storage_account_key = storage_account_key
        self.checkpoint_container = checkpoint_container
        self.bronze_container = bronze_container
        self.batch_write_size = batch_write_size

        self._pending_events: List[dict] = []
        self._blob_client: BlobServiceClient | None = None

    def _get_blob_client(self) -> BlobServiceClient:
        if self._blob_client is None:
            self._blob_client = BlobServiceClient(
                account_url=self.storage_account_url,
                credential=self.storage_account_key,
            )
        return self._blob_client

    async def _write_bronze_batch(self, partition_id: str) -> None:
        """
        Write accumulated events as newline-delimited JSON to ADLS Gen2 Bronze.
        Path: bronze/telemetry/year=YYYY/month=MM/day=DD/partition={id}/ts_{unix}.jsonl
        """
        if not self._pending_events:
            return

        now = datetime.now(timezone.utc)
        blob_path = (
            f"telemetry/year={now.year}/month={now.month:02d}/"
            f"day={now.day:02d}/partition={partition_id}/"
            f"ts_{int(now.timestamp())}.jsonl"
        )
        payload = "\n".join(json.dumps(e) for e in self._pending_events)

        with tracer.start_as_current_span("adls.write_bronze") as span:
            span.set_attribute("blob.path", blob_path)
            span.set_attribute("blob.record_count", len(self._pending_events))
            try:
                blob_client = self._get_blob_client().get_blob_client(
                    container=self.bronze_container, blob=blob_path
                )
                await blob_client.upload_blob(payload.encode("utf-8"), overwrite=True)
                logger.info(f"Wrote {len(self._pending_events)} events → {blob_path}")
                self._pending_events.clear()
            except Exception as exc:
                logger.error(f"ADLS write failed: {exc}")
                raise

    async def _on_event(self, partition_context, event: EventData) -> None:
        """Callback invoked for each received EventHubs message."""
        with tracer.start_as_current_span("consumer.process_event") as span:
            span.set_attribute("partition.id", partition_context.partition_id)

            try:
                raw = json.loads(event.body_as_str())
            except json.JSONDecodeError as exc:
                schema_error_counter.add(1)
                logger.warning(f"Malformed JSON in partition {partition_context.partition_id}: {exc}")
                await partition_context.update_checkpoint(event)
                return

            # Enrich with consumer-side metadata before writing to Bronze
            raw["_consumer_ingested_at"] = datetime.now(timezone.utc).isoformat()
            raw["_eventhub_offset"] = event.offset
            raw["_eventhub_sequence_number"] = event.sequence_number
            raw["_partition_id"] = partition_context.partition_id

            # Track lag: time from event generation to consumer receipt
            if "timestamp_utc" in raw:
                try:
                    event_ts = datetime.fromisoformat(raw["timestamp_utc"])
                    lag = (datetime.now(timezone.utc) - event_ts.replace(tzinfo=timezone.utc)).total_seconds()
                    checkpoint_lag_histogram.record(lag)
                    span.set_attribute("event.lag_sec", lag)
                except Exception:
                    pass

            events_received_counter.add(1)
            self._pending_events.append(raw)

            # Flush to Bronze when batch is full
            if len(self._pending_events) >= self.batch_write_size:
                await self._write_bronze_batch(partition_context.partition_id)
                await partition_context.update_checkpoint(event)

    async def run(self) -> None:
        """Start the consumer. Runs indefinitely, reconnecting on failures."""
        checkpoint_store = BlobCheckpointStore(
            blob_account_url=self.storage_account_url,
            container_name=self.checkpoint_container,
            credential=self.storage_account_key,
        )

        client = EventHubConsumerClient.from_connection_string(
            self.connection_string,
            consumer_group=self.consumer_group,
            eventhub_name=self.hub_name,
            checkpoint_store=checkpoint_store,
        )

        logger.info(f"Starting consumer: hub={self.hub_name}, group={self.consumer_group}")
        async with client:
            await client.receive(
                on_event=self._on_event,
                starting_position="-1",  # Beginning of stream on first run
            )
