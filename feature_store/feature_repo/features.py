"""
features.py — Feast Feature View definitions.

Defines what features are available, where they come from,
and how long they're valid (TTL). These power:
  - Online serving: low-latency feature retrieval during model inference
  - Offline training: historical feature materialization for RL datasets
"""

from datetime import timedelta

import pandas as pd
from feast import Feature, FeatureView, FileSource, ValueType

from entities import session_entity, tenant_entity, user_entity

# ──────────────────────────────────────────────────────────────
# Data Sources
# ──────────────────────────────────────────────────────────────

# Gold-layer Parquet written by Databricks notebook 03_gold_feature_store.py
session_source = FileSource(
    path="abfss://telemetry-lakehouse@${STORAGE_ACCOUNT}.dfs.core.windows.net/feature-store/session_features",
    timestamp_field="feature_computed_at",
    file_format="parquet",
)

# ──────────────────────────────────────────────────────────────
# Feature Views
# ──────────────────────────────────────────────────────────────

session_quality_features = FeatureView(
    name="session_quality_features",
    entities=[session_entity],
    ttl=timedelta(hours=24),
    source=session_source,
    features=[
        Feature(name="reward_score",            dtype=ValueType.DOUBLE),
        Feature(name="positive_rate",           dtype=ValueType.DOUBLE),
        Feature(name="negative_rate",           dtype=ValueType.DOUBLE),
        Feature(name="thumbs_up_count",         dtype=ValueType.INT32),
        Feature(name="thumbs_down_count",       dtype=ValueType.INT32),
        Feature(name="correction_count",        dtype=ValueType.INT32),
        Feature(name="copy_action_count",       dtype=ValueType.INT32),
        Feature(name="avg_correction_distance", dtype=ValueType.DOUBLE),
    ],
    tags={
        "consumer": "rl_training",
        "layer": "gold",
        "update_frequency": "15min",
    },
    description="Session-level quality signals used as RL reward inputs",
)

session_engagement_features = FeatureView(
    name="session_engagement_features",
    entities=[session_entity],
    ttl=timedelta(hours=24),
    source=session_source,
    features=[
        Feature(name="prompt_count",             dtype=ValueType.INT32),
        Feature(name="total_tokens_consumed",    dtype=ValueType.INT64),
        Feature(name="tokens_per_prompt",        dtype=ValueType.DOUBLE),
        Feature(name="avg_latency_ms",           dtype=ValueType.DOUBLE),
        Feature(name="p95_latency_ms",           dtype=ValueType.DOUBLE),
        Feature(name="session_duration_sec",     dtype=ValueType.DOUBLE),
        Feature(name="avg_context_utilization",  dtype=ValueType.DOUBLE),
        Feature(name="unique_categories_used",   dtype=ValueType.INT32),
    ],
    tags={
        "consumer": "model_eval,rl_training",
        "layer": "gold",
    },
    description="Session engagement and throughput features",
)

variant_routing_features = FeatureView(
    name="variant_routing_features",
    entities=[tenant_entity],
    ttl=timedelta(hours=1),   # Short TTL — used for real-time A/B routing decisions
    source=session_source,
    features=[
        Feature(name="model_variant",   dtype=ValueType.STRING),
        Feature(name="avg_reward_score", dtype=ValueType.DOUBLE),
    ],
    tags={
        "consumer": "inference_router",
        "layer": "gold",
        "update_frequency": "15min",
    },
    description="Per-tenant model variant assignment and current reward score",
)
