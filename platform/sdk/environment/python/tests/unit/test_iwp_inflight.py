"""Unit tests for the per-env in-flight tracker (M2, design §5.2(b))."""

import unittest

from adx_environment.inflight import EnvInflightState, InflightEvent


class InflightTrackerTests(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.tracker = EnvInflightState(
            on_event=lambda event, arg: self.events.append(event)
        )

    def test_register_and_age(self):
        record = self.tracker.register_inference("r1")
        self.assertGreaterEqual(record.sent_at, 0.0)
        self.assertIn(InflightEvent.INFERENCE_REGISTERED, self.events)
        self.assertEqual(self.tracker.oldest_inference_sent_at(), record.sent_at)

    def test_ineligible_streaming_records_do_not_drive_age(self):
        eligible = self.tracker.register_inference("r1", trigger_eligible=True)
        self.tracker.register_inference("r2", trigger_eligible=False)
        self.assertEqual(
            self.tracker.oldest_inference_sent_at(), eligible.sent_at
        )

    def test_no_inflight_returns_none(self):
        self.assertIsNone(self.tracker.oldest_inference_sent_at())

    def test_mark_delivered_sets_delivery_quiet_flag(self):
        self.tracker.register_inference("r1")
        self.tracker.mark_delivered("r1")
        self.assertTrue(self.tracker.any_delivery_in_progress())
        self.assertIn(InflightEvent.DELIVERY_STARTED, self.events)
        self.tracker.mark_delivered("r1")  # idempotent
        self.tracker.complete_inference("r1")
        self.assertFalse(self.tracker.any_delivery_in_progress())
        self.assertIn(InflightEvent.INFERENCE_COMPLETED, self.events)
        self.assertEqual(self.tracker.inference_count, 0)

    def test_non_inference_counter_events_fire_once_at_zero(self):
        self.tracker.non_inflight_increment()
        self.tracker.non_inflight_increment()
        self.assertEqual(self.tracker.non_inference_count, 2)
        self.tracker.non_inflight_decrement()
        self.assertEqual(
            self.events.count(InflightEvent.NON_INFERENCE_ZERO), 0
        )
        self.tracker.non_inflight_decrement()
        self.assertEqual(
            self.events.count(InflightEvent.NON_INFERENCE_ZERO), 1
        )
        self.tracker.non_inflight_decrement()  # clamps at zero
        self.assertEqual(self.tracker.non_inference_count, 0)
        self.assertEqual(
            self.events.count(InflightEvent.NON_INFERENCE_ZERO), 1
        )

    def test_ws_streams_count_and_events(self):
        self.tracker.ws_opened()
        self.tracker.ws_opened()
        self.assertEqual(self.tracker.ws_stream_count, 2)
        self.assertEqual(self.events.count(InflightEvent.WS_OPENED), 2)
        self.tracker.ws_closed()
        self.assertEqual(self.tracker.ws_stream_count, 1)
        self.tracker.ws_closed()
        self.assertEqual(self.events.count(InflightEvent.WS_CLOSED), 2)

    def test_session_reset_clears_all_and_emits_once(self):
        self.tracker.register_inference("r1")
        self.tracker.non_inflight_increment()
        self.tracker.ws_opened()
        self.tracker.reset_session()
        self.assertEqual(self.tracker.inference_count, 0)
        self.assertEqual(self.tracker.non_inference_count, 0)
        self.assertEqual(self.tracker.ws_stream_count, 0)
        self.assertEqual(self.events.count(InflightEvent.SESSION_RESET), 1)
        # Second reset with no in-flight content is silent.
        self.tracker.reset_session()
        self.assertEqual(self.events.count(InflightEvent.SESSION_RESET), 1)

    def test_purity_view_across_mixed_inflight(self):
        self.tracker.register_inference("r1")
        self.tracker.non_inflight_increment()
        self.assertEqual(self.tracker.non_inference_count, 1)
        self.tracker.non_inflight_decrement()
        self.assertEqual(self.tracker.non_inference_count, 0)


if __name__ == "__main__":
    unittest.main()
