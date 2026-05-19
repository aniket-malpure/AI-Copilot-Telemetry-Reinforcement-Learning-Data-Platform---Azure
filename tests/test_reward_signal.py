"""
tests/test_reward_signal.py — Unit tests for the RL reward signal aggregator.
"""

import unittest

import numpy as np
import pandas as pd

from rl_feedback.reward_signal import RewardSignalAggregator, RLTrainingRecord


class TestRewardSignalAggregator(unittest.TestCase):

    def setUp(self):
        self.agg = RewardSignalAggregator(min_reward_confidence=0.3)

    def _make_row(self, **kwargs) -> pd.Series:
        defaults = dict(
            session_id="sess-test",
            model_variant="control",
            prompt_category="code_generation",
            avg_latency_ms=500.0,
            prompt_count=3,
            total_tokens_consumed=1500,
            avg_context_utilization=0.3,
            session_duration_sec=120.0,
            thumbs_up_count=0,
            thumbs_down_count=0,
            copy_action_count=0,
            correction_count=0,
            regenerate_count=0,
            avg_correction_distance=0.0,
            event_date="2025-08-15",
        )
        defaults.update(kwargs)
        return pd.Series(defaults)

    # ── Explicit reward tests ────────────────────────────────────
    def test_thumbs_up_gives_high_explicit_reward(self):
        row = self._make_row(thumbs_up_count=3, thumbs_down_count=0)
        reward, confidence = self.agg.compute_explicit_reward(row)
        self.assertGreater(reward, 0.7)
        self.assertGreater(confidence, 0.0)

    def test_thumbs_down_gives_low_explicit_reward(self):
        row = self._make_row(thumbs_up_count=0, thumbs_down_count=3)
        reward, confidence = self.agg.compute_explicit_reward(row)
        self.assertLess(reward, 0.3)

    def test_no_explicit_signals_returns_neutral(self):
        row = self._make_row()
        reward, confidence = self.agg.compute_explicit_reward(row)
        self.assertEqual(reward, 0.5)
        self.assertEqual(confidence, 0.0)

    def test_mixed_signals_returns_near_neutral(self):
        row = self._make_row(thumbs_up_count=2, thumbs_down_count=2)
        reward, confidence = self.agg.compute_explicit_reward(row)
        self.assertAlmostEqual(reward, 0.5, delta=0.05)

    # ── Implicit reward tests ────────────────────────────────────
    def test_copy_action_increases_implicit_reward(self):
        row_base = self._make_row()
        row_copy = self._make_row(copy_action_count=2, prompt_count=3)
        base_reward = self.agg.compute_implicit_reward(row_base)
        copy_reward = self.agg.compute_implicit_reward(row_copy)
        self.assertGreater(copy_reward, base_reward)

    def test_corrections_decrease_implicit_reward(self):
        row_base = self._make_row()
        row_corrected = self._make_row(correction_count=3, prompt_count=3)
        base_reward = self.agg.compute_implicit_reward(row_base)
        corrected_reward = self.agg.compute_implicit_reward(row_corrected)
        self.assertLess(corrected_reward, base_reward)

    def test_high_latency_penalizes_reward(self):
        row_fast = self._make_row(avg_latency_ms=200.0)
        row_slow = self._make_row(avg_latency_ms=5000.0)
        fast_reward = self.agg.compute_implicit_reward(row_fast)
        slow_reward = self.agg.compute_implicit_reward(row_slow)
        self.assertGreater(fast_reward, slow_reward)

    def test_implicit_reward_always_bounded(self):
        row = self._make_row(
            correction_count=20, regenerate_count=10, avg_latency_ms=10000, prompt_count=1
        )
        reward = self.agg.compute_implicit_reward(row)
        self.assertGreaterEqual(reward, 0.0)
        self.assertLessEqual(reward, 1.0)

    # ── Confidence tests ─────────────────────────────────────────
    def test_more_prompts_increases_confidence(self):
        c1 = self.agg.compute_reward_confidence(self._make_row(prompt_count=1))
        c3 = self.agg.compute_reward_confidence(self._make_row(prompt_count=3))
        self.assertGreater(c3, c1)

    def test_explicit_signals_boost_confidence(self):
        c_implicit = self.agg.compute_reward_confidence(self._make_row(prompt_count=3))
        c_explicit = self.agg.compute_reward_confidence(
            self._make_row(prompt_count=3, thumbs_up_count=1)
        )
        self.assertGreater(c_explicit, c_implicit)

    # ── Build training record ────────────────────────────────────
    def test_low_confidence_session_filtered_out(self):
        row = self._make_row(prompt_count=0)   # Zero prompts → zero confidence
        record = self.agg.build_training_record(row)
        self.assertIsNone(record)

    def test_high_confidence_session_included(self):
        row = self._make_row(prompt_count=5, thumbs_up_count=2)
        record = self.agg.build_training_record(row)
        self.assertIsNotNone(record)
        self.assertIsInstance(record, RLTrainingRecord)

    def test_reward_score_in_range(self):
        row = self._make_row(prompt_count=4, thumbs_up_count=3)
        record = self.agg.build_training_record(row)
        self.assertGreaterEqual(record.reward_score, 0.0)
        self.assertLessEqual(record.reward_score, 1.0)

    # ── Dataset and variant stats ────────────────────────────────
    def test_build_dataset_filters_low_confidence(self):
        rows = [
            self._make_row(session_id=f"sess-{i}", prompt_count=i % 2)  # Alternating 0 and 1
            for i in range(10)
        ]
        df = pd.DataFrame(rows)
        result = self.agg.build_dataset(df)
        # Sessions with 0 prompts should be filtered
        self.assertFalse(result.empty)
        self.assertLess(len(result), len(df))

    def test_variant_stats_identifies_winner(self):
        rows = (
            [self._make_row(session_id=f"ctrl-{i}", model_variant="control",
                            thumbs_up_count=1, prompt_count=3) for i in range(1500)]
            + [self._make_row(session_id=f"va-{i}", model_variant="variant_a",
                              thumbs_down_count=1, prompt_count=3) for i in range(1500)]
        )
        df = pd.DataFrame(rows)
        training_df = self.agg.build_dataset(df)
        stats = self.agg.compute_variant_stats(training_df)
        winner_row = stats[stats["is_winner"]]
        self.assertEqual(len(winner_row), 1)
        self.assertEqual(winner_row.iloc[0]["model_variant"], "control")


if __name__ == "__main__":
    unittest.main()
