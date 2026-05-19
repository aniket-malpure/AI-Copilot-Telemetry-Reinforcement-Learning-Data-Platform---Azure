"""
tests/test_ingestion.py — Unit tests for telemetry schema validation
and EventHubs producer batching logic.
"""

import json
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from ingestion.producer.schemas import (
    ModelVariant,
    PromptCategory,
    SessionSummary,
    SignalType,
    TelemetryEvent,
)
from ingestion.producer.telemetry_producer import SessionTracker, _simulate_session_events


class TestTelemetryEventSchema(unittest.TestCase):

    def _make_valid_event(self, **kwargs):
        defaults = dict(
            session_id="sess-abc123",
            user_id_hash="a" * 64,   # Valid SHA-256 hex string
            tenant_id="tenant_0001",
            signal_type=SignalType.PROMPT_SUBMITTED,
        )
        defaults.update(kwargs)
        return TelemetryEvent(**defaults)

    def test_valid_event_creation(self):
        event = self._make_valid_event()
        self.assertIsNotNone(event.event_id)
        self.assertEqual(event.signal_type, SignalType.PROMPT_SUBMITTED)
        self.assertEqual(event.model_variant, ModelVariant.CONTROL)

    def test_event_id_auto_generated(self):
        e1 = self._make_valid_event()
        e2 = self._make_valid_event()
        self.assertNotEqual(e1.event_id, e2.event_id)

    def test_invalid_user_id_hash_length(self):
        with self.assertRaises(Exception):
            self._make_valid_event(user_id_hash="too_short")

    def test_prompt_token_count_clipped(self):
        # Should raise if token count exceeds model max
        with self.assertRaises(Exception):
            self._make_valid_event(prompt_token_count=99999)

    def test_user_rating_range_validation(self):
        with self.assertRaises(Exception):
            self._make_valid_event(user_rating=6)   # Max is 5
        with self.assertRaises(Exception):
            self._make_valid_event(user_rating=0)   # Min is 1

    def test_to_eventhub_dict_serializable(self):
        event = self._make_valid_event(
            signal_type=SignalType.THUMBS_UP,
            model_variant=ModelVariant.VARIANT_A,
            prompt_category=PromptCategory.CODE_GENERATION,
        )
        d = event.to_eventhub_dict()
        # Must be JSON serializable
        json_str = json.dumps(d)
        self.assertIn("event_id", d)
        self.assertEqual(d["signal_type"], "thumbs_up")
        self.assertEqual(d["model_variant"], "variant_a")
        self.assertEqual(d["prompt_category"], "code_generation")

    def test_timestamp_serialized_as_iso_string(self):
        event = self._make_valid_event()
        d = event.to_eventhub_dict()
        # Should be parseable as ISO datetime
        datetime.fromisoformat(d["timestamp_utc"])


class TestSessionTracker(unittest.TestCase):

    def _make_tracker(self):
        return SessionTracker(
            session_id="sess-test",
            user_id_hash="b" * 64,
            tenant_id="tenant_test",
            variant=ModelVariant.CONTROL,
        )

    def _make_event(self, signal_type: SignalType) -> TelemetryEvent:
        return TelemetryEvent(
            session_id="sess-test",
            user_id_hash="b" * 64,
            tenant_id="tenant_test",
            signal_type=signal_type,
        )

    def test_thumbs_up_increases_reward(self):
        tracker = self._make_tracker()
        # Add a prompt and thumbs up
        tracker.add_event(self._make_event(SignalType.PROMPT_SUBMITTED))
        tracker.add_event(self._make_event(SignalType.THUMBS_UP))
        summary = tracker.to_summary()
        summary.compute_reward()
        self.assertGreater(summary.computed_reward_score, 0.5)

    def test_thumbs_down_decreases_reward(self):
        tracker = self._make_tracker()
        tracker.add_event(self._make_event(SignalType.PROMPT_SUBMITTED))
        tracker.add_event(self._make_event(SignalType.THUMBS_DOWN))
        summary = tracker.to_summary()
        summary.compute_reward()
        self.assertLess(summary.computed_reward_score, 0.5)

    def test_reward_score_bounded_0_to_1(self):
        tracker = self._make_tracker()
        for _ in range(20):
            tracker.add_event(self._make_event(SignalType.THUMBS_DOWN))
            tracker.add_event(self._make_event(SignalType.REGENERATE_REQUEST))
        summary = tracker.to_summary()
        score = summary.compute_reward()
        self.assertGreaterEqual(score, 0.0)
        self.assertLessEqual(score, 1.0)

    def test_empty_session_returns_neutral_reward(self):
        tracker = self._make_tracker()
        summary = tracker.to_summary()
        score = summary.compute_reward()
        self.assertEqual(score, 0.5)   # Neutral for no interactions

    def test_summary_counts_correct(self):
        tracker = self._make_tracker()
        tracker.add_event(self._make_event(SignalType.THUMBS_UP))
        tracker.add_event(self._make_event(SignalType.THUMBS_UP))
        tracker.add_event(self._make_event(SignalType.THUMBS_DOWN))
        tracker.add_event(self._make_event(SignalType.COPY_ACTION))
        summary = tracker.to_summary()
        self.assertEqual(summary.thumbs_up_count, 2)
        self.assertEqual(summary.thumbs_down_count, 1)
        self.assertEqual(summary.copy_action_count, 1)


class TestSessionSimulation(unittest.TestCase):

    def test_simulation_produces_events(self):
        events = _simulate_session_events("sess-sim", "c" * 64, "tenant_001")
        self.assertGreater(len(events), 0)

    def test_simulation_starts_with_session_start(self):
        events = _simulate_session_events("sess-sim", "c" * 64, "tenant_001")
        self.assertEqual(events[0].signal_type, SignalType.SESSION_START)

    def test_simulation_ends_with_session_end(self):
        events = _simulate_session_events("sess-sim", "c" * 64, "tenant_001")
        self.assertEqual(events[-1].signal_type, SignalType.SESSION_END)

    def test_all_events_share_session_id(self):
        session_id = "sess-consistent"
        events = _simulate_session_events(session_id, "d" * 64, "tenant_002")
        for event in events:
            self.assertEqual(event.session_id, session_id)


if __name__ == "__main__":
    unittest.main()
