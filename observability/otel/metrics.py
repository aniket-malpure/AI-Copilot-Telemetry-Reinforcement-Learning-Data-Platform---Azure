"""
metrics.py — OpenTelemetry metrics instrumentation for pipeline SLIs/SLOs.

Defines all platform metrics and exports them to Prometheus via OTLP.
Grafana dashboards read from Prometheus to visualize:
  - EventHubs consumer lag (data freshness SLI)
  - Bronze/Silver/Gold record counts (throughput)
  - Anomaly detection alerts (data quality SLO)
  - Feature store cache hit rate (inference SLI)
  - RL reward score distribution (model quality KPI)
"""

import os
from typing import Optional

from opentelemetry import metrics
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource


def setup_metrics(service_name: str = "copilot-telemetry-platform") -> metrics.Meter:
    """Initialize OTel metrics with Prometheus OTLP exporter."""
    resource = Resource.create({"service.name": service_name})

    otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if otlp_endpoint:
        exporter = OTLPMetricExporter(endpoint=otlp_endpoint, insecure=True)
        reader = PeriodicExportingMetricReader(exporter, export_interval_millis=15_000)
    else:
        from opentelemetry.sdk.metrics.export import ConsoleMetricExporter
        reader = PeriodicExportingMetricReader(ConsoleMetricExporter(), export_interval_millis=60_000)

    provider = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(provider)
    return metrics.get_meter(service_name)


class PipelineMetrics:
    """
    Centralized metric registry for the telemetry platform.

    Usage:
        pm = PipelineMetrics()
        pm.record_events_received(count=500, partition="3")
        pm.record_reward_score(score=0.72, variant="variant_a")
    """

    def __init__(self, service_name: str = "copilot-telemetry-platform"):
        self._meter = setup_metrics(service_name)
        self._init_instruments()

    def _init_instruments(self):
        # ── Ingestion metrics ──────────────────────────────────
        self.events_received = self._meter.create_counter(
            "pipeline.events_received_total",
            description="Total events received from EventHubs",
            unit="events",
        )
        self.consumer_lag_ms = self._meter.create_histogram(
            "pipeline.consumer_lag_ms",
            description="Time between event enqueue and consumer receipt",
            unit="ms",
        )
        self.schema_errors = self._meter.create_counter(
            "pipeline.schema_errors_total",
            description="Schema validation failures in Bronze ingestion",
        )

        # ── Streaming metrics ──────────────────────────────────
        self.bronze_records_written = self._meter.create_counter(
            "pipeline.bronze_records_written_total",
            description="Records written to Bronze Delta table",
        )
        self.silver_records_merged = self._meter.create_counter(
            "pipeline.silver_records_merged_total",
            description="Records merged into Silver Delta table",
        )
        self.gold_sessions_computed = self._meter.create_counter(
            "pipeline.gold_sessions_computed_total",
            description="Session features computed and written to Gold",
        )
        self.batch_processing_ms = self._meter.create_histogram(
            "pipeline.batch_processing_ms",
            description="Processing time per Databricks micro-batch",
            unit="ms",
        )

        # ── RL / Model quality metrics ─────────────────────────
        self.reward_score = self._meter.create_histogram(
            "model.reward_score",
            description="Distribution of computed reward scores per session",
        )
        self.positive_rate = self._meter.create_histogram(
            "model.positive_signal_rate",
            description="Fraction of interactions with positive user signals",
        )

        # ── Feature store metrics ──────────────────────────────
        self.feature_retrieval_ms = self._meter.create_histogram(
            "feature_store.retrieval_latency_ms",
            description="Online feature retrieval latency from Redis",
            unit="ms",
        )
        self.feature_cache_misses = self._meter.create_counter(
            "feature_store.cache_misses_total",
            description="Sessions with no features in online store",
        )

        # ── Anomaly detection metrics ──────────────────────────
        self.anomalies_detected = self._meter.create_counter(
            "anomaly.detected_total",
            description="Total data mesh anomalies detected",
        )
        self.anomalies_auto_remediated = self._meter.create_counter(
            "anomaly.auto_remediated_total",
            description="Anomalies resolved without human intervention",
        )

    def record_events_received(self, count: int, partition: str, hub: str = "telemetry"):
        self.events_received.add(count, {"partition": partition, "hub": hub})

    def record_consumer_lag(self, lag_ms: float, partition: str):
        self.consumer_lag_ms.record(lag_ms, {"partition": partition})

    def record_reward_score(self, score: float, variant: str):
        self.reward_score.record(score, {"model_variant": variant})

    def record_feature_retrieval(self, latency_ms: float, hit: bool):
        self.feature_retrieval_ms.record(latency_ms)
        if not hit:
            self.feature_cache_misses.add(1)

    def record_anomaly(self, anomaly_type: str, severity: str, auto_remediated: bool):
        self.anomalies_detected.add(1, {"type": anomaly_type, "severity": severity})
        if auto_remediated:
            self.anomalies_auto_remediated.add(1, {"type": anomaly_type})
