"""
reward_signal.py — RL reward signal aggregation pipeline.

Aggregates session-level reward scores from the Gold Feature Store
into training-ready RLHF (Reinforcement Learning from Human Feedback) datasets.

The reward signal computation combines:
  1. Explicit feedback: thumbs up/down, star ratings
  2. Implicit behavioral signals: copy actions, regenerate requests, edit distance
  3. Engagement quality: session duration, token efficiency, context utilization

Output: Parquet files ready for model retraining on Azure ML / Databricks ML
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class RLTrainingRecord:
    """One row in the RLHF training dataset."""
    session_id: str
    model_variant: str
    prompt_category: Optional[str]

    # Input features (observation)
    avg_latency_ms: float
    prompt_count: int
    total_tokens: int
    avg_context_utilization: float
    session_duration_sec: float

    # Reward signal components
    thumbs_up_count: int
    thumbs_down_count: int
    copy_action_count: int
    correction_count: int
    regenerate_count: int
    avg_correction_distance: float

    # Computed reward (label)
    reward_score: float
    reward_confidence: float   # Higher when more explicit signals available

    # Metadata
    event_date: str
    computed_at: str


class RewardSignalAggregator:
    """
    Builds RLHF training datasets from Gold-layer session features.

    Design principles:
      - Separate explicit signals (ratings) from implicit signals (behavior)
      - Weight explicit signals higher when available (confidence-weighted reward)
      - Apply variance reduction via session-count normalization
      - Filter low-confidence sessions (too few interactions)
    """

    # Reward weight configuration
    EXPLICIT_WEIGHT = 0.6     # Weight of explicit user ratings in reward
    IMPLICIT_WEIGHT = 0.4     # Weight of behavioral signals

    # Confidence thresholds
    MIN_PROMPTS_FOR_HIGH_CONFIDENCE = 3
    MIN_EXPLICIT_SIGNALS = 1

    def __init__(self, min_reward_confidence: float = 0.3):
        self.min_reward_confidence = min_reward_confidence

    def compute_explicit_reward(self, row: pd.Series) -> Tuple[float, float]:
        """
        Compute reward from explicit user signals (thumbs, ratings).
        Returns (reward, confidence).
        """
        explicit_count = row.get("thumbs_up_count", 0) + row.get("thumbs_down_count", 0)
        if explicit_count == 0:
            return 0.5, 0.0   # Neutral, zero confidence

        net_positive = row.get("thumbs_up_count", 0) - row.get("thumbs_down_count", 0)
        reward = 0.5 + (net_positive / max(explicit_count, 1)) * 0.5
        confidence = min(explicit_count / 5.0, 1.0)  # Max confidence at 5+ signals
        return float(np.clip(reward, 0.0, 1.0)), confidence

    def compute_implicit_reward(self, row: pd.Series) -> float:
        """
        Compute reward from implicit behavioral signals.
        No confidence adjustment — these are always available.
        """
        prompt_count = max(row.get("prompt_count", 1), 1)

        positive = (
            row.get("copy_action_count", 0) * 0.3
        ) / prompt_count

        negative = (
            row.get("correction_count", 0) * 0.15
            + row.get("regenerate_count", 0) * 0.20
        ) / prompt_count

        # Latency penalty: responses > 2s hurt engagement
        latency_ms = row.get("avg_latency_ms", 500)
        latency_penalty = max(0, (latency_ms - 2000) / 10000) * 0.1

        raw = 0.5 + positive - negative - latency_penalty
        return float(np.clip(raw, 0.0, 1.0))

    def compute_reward_confidence(self, row: pd.Series) -> float:
        """
        Estimate confidence in the reward signal for this session.
        Used to weight training examples — low-confidence sessions contribute less.
        """
        explicit_signals = row.get("thumbs_up_count", 0) + row.get("thumbs_down_count", 0)
        prompt_count = row.get("prompt_count", 0)

        base_confidence = min(prompt_count / self.MIN_PROMPTS_FOR_HIGH_CONFIDENCE, 1.0)
        explicit_boost = min(explicit_signals / self.MIN_EXPLICIT_SIGNALS, 1.0) * 0.3

        return float(np.clip(base_confidence + explicit_boost, 0.0, 1.0))

    def build_training_record(self, row: pd.Series) -> Optional[RLTrainingRecord]:
        """Convert a Gold-layer session row into an RLHF training record."""
        explicit_reward, explicit_confidence = self.compute_explicit_reward(row)
        implicit_reward = self.compute_implicit_reward(row)

        # Confidence-weighted blend of explicit and implicit reward
        if explicit_confidence > 0:
            reward = (
                explicit_reward * self.EXPLICIT_WEIGHT * explicit_confidence
                + implicit_reward * self.IMPLICIT_WEIGHT
            ) / (self.EXPLICIT_WEIGHT * explicit_confidence + self.IMPLICIT_WEIGHT)
        else:
            reward = implicit_reward

        confidence = self.compute_reward_confidence(row)

        # Filter out sessions below confidence threshold
        if confidence < self.min_reward_confidence:
            return None

        return RLTrainingRecord(
            session_id=str(row.get("session_id", "")),
            model_variant=str(row.get("model_variant", "control")),
            prompt_category=row.get("prompt_category"),
            avg_latency_ms=float(row.get("avg_latency_ms", 0)),
            prompt_count=int(row.get("prompt_count", 0)),
            total_tokens=int(row.get("total_tokens_consumed", 0)),
            avg_context_utilization=float(row.get("avg_context_utilization", 0)),
            session_duration_sec=float(row.get("session_duration_sec", 0)),
            thumbs_up_count=int(row.get("thumbs_up_count", 0)),
            thumbs_down_count=int(row.get("thumbs_down_count", 0)),
            copy_action_count=int(row.get("copy_action_count", 0)),
            correction_count=int(row.get("correction_count", 0)),
            regenerate_count=int(row.get("regenerate_count", 0)),
            avg_correction_distance=float(row.get("avg_correction_distance", 0)),
            reward_score=round(reward, 6),
            reward_confidence=round(confidence, 4),
            event_date=str(row.get("event_date", "")),
            computed_at=datetime.now(timezone.utc).isoformat(),
        )

    def build_dataset(self, gold_df: pd.DataFrame) -> pd.DataFrame:
        """
        Convert Gold session DataFrame → RLHF training Parquet.

        Args:
            gold_df: DataFrame from gold.session_features Delta table

        Returns:
            DataFrame with reward_score, reward_confidence, and all input features.
            Filtered to high-confidence sessions only.
        """
        records = []
        for _, row in gold_df.iterrows():
            record = self.build_training_record(row)
            if record is not None:
                records.append(record.__dict__)

        if not records:
            logger.warning("No training records passed confidence filter.")
            return pd.DataFrame()

        df = pd.DataFrame(records)
        logger.info(
            f"Built {len(df)} training records from {len(gold_df)} sessions "
            f"(avg reward: {df['reward_score'].mean():.3f}, "
            f"avg confidence: {df['reward_confidence'].mean():.3f})"
        )
        return df

    def compute_variant_stats(self, training_df: pd.DataFrame) -> pd.DataFrame:
        """
        Compute per-variant reward statistics for A/B evaluation.
        Used to determine which model variant should be promoted.
        """
        if training_df.empty:
            return pd.DataFrame()

        stats = (
            training_df
            .groupby("model_variant")
            .agg(
                session_count=("session_id", "count"),
                mean_reward=("reward_score", "mean"),
                median_reward=("reward_score", "median"),
                reward_p25=("reward_score", lambda x: x.quantile(0.25)),
                reward_p75=("reward_score", lambda x: x.quantile(0.75)),
                mean_confidence=("reward_confidence", "mean"),
                mean_latency_ms=("avg_latency_ms", "mean"),
                mean_prompts=("prompt_count", "mean"),
            )
            .reset_index()
        )

        # Winning variant: highest mean reward with >= 1000 sessions
        eligible = stats[stats["session_count"] >= 1000]
        if not eligible.empty:
            winner = eligible.loc[eligible["mean_reward"].idxmax(), "model_variant"]
            stats["is_winner"] = stats["model_variant"] == winner
        else:
            stats["is_winner"] = False

        return stats

    def save_training_dataset(
        self,
        training_df: pd.DataFrame,
        output_path: str,
        partition_date: Optional[str] = None,
    ) -> str:
        """Write RLHF training Parquet to ADLS for model retraining pipeline."""
        if training_df.empty:
            logger.warning("Empty training dataset — skipping write.")
            return ""

        date_str = partition_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        full_path = f"{output_path}/date={date_str}/rl_training_{int(datetime.now().timestamp())}.parquet"

        training_df.to_parquet(full_path, index=False, compression="snappy")
        logger.info(f"Saved {len(training_df)} training records to {full_path}")
        return full_path
