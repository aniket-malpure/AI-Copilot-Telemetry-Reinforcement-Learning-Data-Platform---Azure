"""
tests/test_anomaly_detection.py — Unit tests for the data mesh anomaly detector.
"""

import unittest
from unittest.mock import MagicMock, patch

from observability.anomaly.detector import AnomalyThresholds, DataMeshAnomalyDetector


class TestNullRateCheck(unittest.TestCase):

    def setUp(self):
        self.detector = DataMeshAnomalyDetector(
            eventhub_connection_string="Endpoint=sb://fake/",
            thresholds=AnomalyThresholds(max_null_rate=0.05),
        )

    def _make_stats(self, null_count: int, total_count: int) -> dict:
        return {
            "column_stats": {
                "event_id": {"null_count": null_count, "total_count": total_count},
            }
        }

    def test_no_anomaly_below_threshold(self):
        stats = self._make_stats(null_count=3, total_count=100)
        results = self.detector.check_null_rates(stats["column_stats"])
        self.assertEqual(len(results), 0)

    def test_anomaly_detected_above_threshold(self):
        stats = self._make_stats(null_count=10, total_count=100)  # 10% > 5% threshold
        results = self.detector.check_null_rates(stats["column_stats"])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].anomaly_type, "null_spike")

    def test_critical_severity_above_20_pct(self):
        stats = self._make_stats(null_count=25, total_count=100)  # 25% nulls
        results = self.detector.check_null_rates(stats["column_stats"])
        self.assertEqual(results[0].severity, "critical")

    def test_medium_severity_at_7_pct(self):
        stats = self._make_stats(null_count=7, total_count=100)
        results = self.detector.check_null_rates(stats["column_stats"])
        self.assertEqual(results[0].severity, "medium")


class TestThroughputDrop(unittest.TestCase):

    def setUp(self):
        self.detector = DataMeshAnomalyDetector(
            eventhub_connection_string="Endpoint=sb://fake/",
            thresholds=AnomalyThresholds(min_throughput_pct_of_baseline=0.70),
        )

    def test_no_anomaly_on_first_check(self):
        # First call establishes baseline — no anomaly
        result = self.detector.check_throughput_drop(1000, "bronze_ingestion")
        self.assertIsNone(result)

    def test_anomaly_on_severe_drop(self):
        self.detector._throughput_baseline["bronze_ingestion"] = 1000.0
        result = self.detector.check_throughput_drop(200, "bronze_ingestion")   # 20% — critical
        self.assertIsNotNone(result)
        self.assertEqual(result.anomaly_type, "throughput_drop")
        self.assertEqual(result.severity, "critical")

    def test_no_anomaly_on_acceptable_drop(self):
        self.detector._throughput_baseline["bronze_ingestion"] = 1000.0
        result = self.detector.check_throughput_drop(800, "bronze_ingestion")   # 80% — fine
        self.assertIsNone(result)


class TestDuplicateRateCheck(unittest.TestCase):

    def setUp(self):
        self.detector = DataMeshAnomalyDetector(
            eventhub_connection_string="Endpoint=sb://fake/",
            thresholds=AnomalyThresholds(max_duplicate_rate=0.02),
        )

    def test_no_anomaly_within_threshold(self):
        result = self.detector.check_duplicate_rate(1000, 15)  # 1.5% — fine
        self.assertIsNone(result)

    def test_anomaly_exceeds_threshold(self):
        result = self.detector.check_duplicate_rate(1000, 50)  # 5% — anomaly
        self.assertIsNotNone(result)
        self.assertEqual(result.anomaly_type, "duplicate_storm")
        self.assertTrue(result.auto_remediated)   # Handled by Bronze dedup


class TestRewardDistributionShift(unittest.TestCase):

    def setUp(self):
        self.detector = DataMeshAnomalyDetector(
            eventhub_connection_string="Endpoint=sb://fake/",
            thresholds=AnomalyThresholds(reward_score_z_score_threshold=2.5),
        )

    def test_no_anomaly_on_first_call(self):
        rewards = [0.6 + 0.1 * (i % 3) for i in range(50)]
        result = self.detector.check_reward_distribution_shift(rewards, "control")
        self.assertIsNone(result)   # First call sets baseline

    def test_anomaly_on_significant_shift(self):
        # Set baseline at ~0.6
        self.detector._reward_baseline = (0.6, 0.1)
        # Simulate a crash to ~0.2 (massive negative shift)
        low_rewards = [0.2 + 0.05 * (i % 3) for i in range(100)]
        result = self.detector.check_reward_distribution_shift(low_rewards, "variant_a")
        self.assertIsNotNone(result)
        self.assertEqual(result.anomaly_type, "reward_distribution_shift")
        self.assertIn("variant_a", result.downstream_models_at_risk)

    def test_no_anomaly_small_variance(self):
        self.detector._reward_baseline = (0.60, 0.10)
        similar_rewards = [0.62 + 0.01 * (i % 3) for i in range(50)]
        result = self.detector.check_reward_distribution_shift(similar_rewards, "control")
        self.assertIsNone(result)

    def test_skips_small_samples(self):
        self.detector._reward_baseline = (0.6, 0.1)
        result = self.detector.check_reward_distribution_shift([0.1, 0.2, 0.1], "control")
        self.assertIsNone(result)   # < 30 samples — skipped


if __name__ == "__main__":
    unittest.main()
