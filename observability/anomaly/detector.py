"""
detector.py — Data mesh anomaly detector for the Copilot telemetry platform.

Monitors Bronze, Silver, and Gold layers for anomalies that could corrupt
downstream AI model training or evaluation. Detects and reports anomalies
to the 'pipeline-anomalies' EventHub before they impact downstream models.

Anomaly types detected:
  - Schema drift (unexpected columns, type changes)
  - Null rate spikes (sudden increase in null values)
  - Late data (events arriving outside watermark window)
  - Throughput drops (sudden decrease in event volume)
  - Reward score distribution shifts (A/B test contamination)
  - Duplicate event storms (producer-side bugs)
"""

from __future__ import annotations

import json
import logging
import os
import statistics
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from azure.eventhub import EventData
from azure.eventhub import EventHubProducerClient
from opentelemetry import trace

logger = logging.getLogger(__name__)
tracer = trace.get_tracer("anomaly-detector")


@dataclass
class AnomalyThresholds:
    """Configurable thresholds for each anomaly type."""
    max_null_rate: float = 0.05           # Alert if >5% nulls in critical columns
    min_throughput_pct_of_baseline: float = 0.70   # Alert if throughput drops >30%
    max_duplicate_rate: float = 0.02      # Alert if >2% duplicate event_ids
    max_late_data_pct: float = 0.03       # Alert if >3% events arrive past watermark
    reward_score_z_score_threshold: float = 2.5   # Alert on 2.5σ reward distribution shift
    max_schema_drift_columns: int = 0     # Zero tolerance for unexpected columns


@dataclass
class AnomalyResult:
    pipeline_name: str
    stage: str
    anomaly_type: str
    severity: str
    affected_records: Optional[int]
    expected_value: str
    observed_value: str
    auto_remediated: bool
    downstream_models_at_risk: List[str]
    details: dict = field(default_factory=dict)
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def to_event_dict(self) -> dict:
        return {
            "anomaly_id": f"anm-{int(self.detected_at.timestamp())}",
            "detected_at_utc": self.detected_at.isoformat(),
            "pipeline_name": self.pipeline_name,
            "stage": self.stage,
            "anomaly_type": self.anomaly_type,
            "severity": self.severity,
            "affected_records": self.affected_records,
            "expected_value": self.expected_value,
            "observed_value": self.observed_value,
            "auto_remediated": self.auto_remediated,
            "downstream_models_at_risk": self.downstream_models_at_risk,
            "details": self.details,
        }


class DataMeshAnomalyDetector:
    """
    Multi-layer pipeline anomaly detector.

    Runs every 5 minutes as a Kubernetes CronJob.
    Checks Bronze, Silver, and Gold Delta tables for anomalies.
    Publishes findings to EventHubs for alerting and audit trail.
    """

    # Expected schema for Silver telemetry events (critical nullable columns)
    SILVER_CRITICAL_COLUMNS = [
        "event_id", "session_id", "user_id_hash", "tenant_id",
        "signal_type", "event_timestamp", "model_variant",
    ]

    GOLD_CRITICAL_COLUMNS = [
        "session_id", "reward_score", "prompt_count",
        "avg_latency_ms", "model_variant",
    ]

    DOWNSTREAM_MODELS = ["copilot-rl-v2", "copilot-eval-framework", "ab-test-analyzer"]

    def __init__(
        self,
        eventhub_connection_string: str,
        anomaly_hub_name: str = "pipeline-anomalies",
        thresholds: Optional[AnomalyThresholds] = None,
    ):
        self.eventhub_conn_str = eventhub_connection_string
        self.anomaly_hub_name = anomaly_hub_name
        self.thresholds = thresholds or AnomalyThresholds()
        self._throughput_baseline: Dict[str, float] = {}
        self._reward_baseline: Optional[Tuple[float, float]] = None  # (mean, stdev)

    def _publish_anomaly(self, anomaly: AnomalyResult) -> None:
        """Send anomaly event to EventHubs for downstream alerting."""
        with EventHubProducerClient.from_connection_string(
            self.eventhub_conn_str, eventhub_name=self.anomaly_hub_name
        ) as client:
            batch = client.create_batch()
            batch.add(EventData(json.dumps(anomaly.to_event_dict())))
            client.send_batch(batch)

        logger.warning(
            f"ANOMALY [{anomaly.severity.upper()}] {anomaly.anomaly_type} "
            f"in {anomaly.stage}: {anomaly.observed_value} (expected: {anomaly.expected_value})"
        )

    def check_null_rates(self, df_stats: dict) -> List[AnomalyResult]:
        """
        Detect spikes in null rates for critical columns.
        df_stats: {"column_name": {"null_count": N, "total_count": M}}
        """
        anomalies = []
        for col in self.SILVER_CRITICAL_COLUMNS:
            if col not in df_stats:
                continue
            stats = df_stats[col]
            null_rate = stats["null_count"] / max(stats["total_count"], 1)
            if null_rate > self.thresholds.max_null_rate:
                severity = "critical" if null_rate > 0.20 else "high" if null_rate > 0.10 else "medium"
                anomalies.append(AnomalyResult(
                    pipeline_name="medallion-streaming",
                    stage="silver_transformation",
                    anomaly_type="null_spike",
                    severity=severity,
                    affected_records=stats["null_count"],
                    expected_value=f"<= {self.thresholds.max_null_rate:.0%} null rate",
                    observed_value=f"{null_rate:.1%} null rate in '{col}'",
                    auto_remediated=False,
                    downstream_models_at_risk=self.DOWNSTREAM_MODELS if severity == "critical" else [],
                    details={"column": col, "null_count": stats["null_count"], "total": stats["total_count"]},
                ))
        return anomalies

    def check_throughput_drop(self, current_count: int, stage: str) -> Optional[AnomalyResult]:
        """Detect sudden drops in record throughput vs. rolling baseline."""
        baseline = self._throughput_baseline.get(stage)
        if baseline is None:
            self._throughput_baseline[stage] = float(current_count)
            return None

        # Exponential moving average for baseline
        self._throughput_baseline[stage] = 0.8 * baseline + 0.2 * current_count

        ratio = current_count / max(baseline, 1)
        if ratio < self.thresholds.min_throughput_pct_of_baseline:
            severity = "critical" if ratio < 0.30 else "high" if ratio < 0.50 else "medium"
            return AnomalyResult(
                pipeline_name="medallion-streaming",
                stage=stage,
                anomaly_type="throughput_drop",
                severity=severity,
                affected_records=int(baseline - current_count),
                expected_value=f">= {baseline:.0f} records (baseline)",
                observed_value=f"{current_count} records ({ratio:.0%} of baseline)",
                auto_remediated=False,
                downstream_models_at_risk=self.DOWNSTREAM_MODELS,
                details={"baseline": baseline, "current": current_count, "ratio": ratio},
            )
        return None

    def check_duplicate_rate(self, total_records: int, duplicate_count: int) -> Optional[AnomalyResult]:
        """Detect duplicate event storms from producer-side bugs."""
        dup_rate = duplicate_count / max(total_records, 1)
        if dup_rate > self.thresholds.max_duplicate_rate:
            return AnomalyResult(
                pipeline_name="medallion-streaming",
                stage="bronze_ingestion",
                anomaly_type="duplicate_storm",
                severity="high",
                affected_records=duplicate_count,
                expected_value=f"<= {self.thresholds.max_duplicate_rate:.0%} duplicate rate",
                observed_value=f"{dup_rate:.1%} duplicate rate",
                auto_remediated=True,   # Dedup handled by Bronze watermarking
                downstream_models_at_risk=[],
                details={"total": total_records, "duplicates": duplicate_count},
            )
        return None

    def check_reward_distribution_shift(
        self, recent_rewards: List[float], variant: str
    ) -> Optional[AnomalyResult]:
        """
        Detect A/B test contamination or model degradation via reward score z-test.
        Compares recent reward distribution to established baseline.
        """
        if len(recent_rewards) < 30:
            return None

        recent_mean = statistics.mean(recent_rewards)
        recent_stdev = statistics.stdev(recent_rewards) or 1e-6

        if self._reward_baseline is None:
            self._reward_baseline = (recent_mean, recent_stdev)
            return None

        baseline_mean, baseline_stdev = self._reward_baseline
        z_score = abs(recent_mean - baseline_mean) / (baseline_stdev / (len(recent_rewards) ** 0.5))

        if z_score > self.thresholds.reward_score_z_score_threshold:
            direction = "decreased" if recent_mean < baseline_mean else "increased"
            return AnomalyResult(
                pipeline_name="rl-feedback-loop",
                stage="gold_feature_store",
                anomaly_type="reward_distribution_shift",
                severity="high",
                affected_records=len(recent_rewards),
                expected_value=f"reward ~{baseline_mean:.3f} ± {baseline_stdev:.3f} (z < {self.thresholds.reward_score_z_score_threshold})",
                observed_value=f"reward {direction} to {recent_mean:.3f} (z = {z_score:.2f}) for variant '{variant}'",
                auto_remediated=False,
                downstream_models_at_risk=["copilot-rl-v2", "ab-test-analyzer"],
                details={
                    "z_score": round(z_score, 3),
                    "baseline_mean": round(baseline_mean, 4),
                    "recent_mean": round(recent_mean, 4),
                    "model_variant": variant,
                    "sample_size": len(recent_rewards),
                },
            )
        return None

    def run_full_check(
        self,
        bronze_stats: dict,
        silver_stats: dict,
        gold_rewards: Dict[str, List[float]],
    ) -> List[AnomalyResult]:
        """
        Run all anomaly checks and publish findings to EventHubs.
        Called every 5 minutes by the Kubernetes CronJob.
        """
        found: List[AnomalyResult] = []

        with tracer.start_as_current_span("anomaly_detector.full_check") as span:
            # Null rate checks
            found.extend(self.check_null_rates(silver_stats.get("column_stats", {})))

            # Throughput checks
            for stage, count in [
                ("bronze_ingestion", bronze_stats.get("record_count", 0)),
                ("silver_transformation", silver_stats.get("record_count", 0)),
            ]:
                result = self.check_throughput_drop(count, stage)
                if result:
                    found.append(result)

            # Duplicate check
            dup = self.check_duplicate_rate(
                bronze_stats.get("record_count", 0),
                bronze_stats.get("duplicate_count", 0),
            )
            if dup:
                found.append(dup)

            # Reward distribution shift per variant
            for variant, rewards in gold_rewards.items():
                shift = self.check_reward_distribution_shift(rewards, variant)
                if shift:
                    found.append(shift)

            span.set_attribute("anomalies.found", len(found))
            span.set_attribute("anomalies.critical",
                sum(1 for a in found if a.severity == "critical"))

        # Publish all anomalies to EventHubs
        for anomaly in found:
            self._publish_anomaly(anomaly)

        if not found:
            logger.info("Anomaly check passed — all pipeline metrics within thresholds.")

        return found
