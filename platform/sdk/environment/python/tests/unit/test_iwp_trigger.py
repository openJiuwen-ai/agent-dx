"""Unit tests for the trigger.

Event-driven evaluation means register/unblock events schedule an evaluation
by themselves; tests here rely on that instead of calling evaluate() twice.
With threshold 0.0 the age condition never blocks, so the remaining
condition order is: precondition -> budget -> age -> purity -> ws (the
delivery-quiet and throughput conditions are deleted).
"""

import asyncio
import threading
import unittest

from adx_environment.inflight import EnvInflightState
from adx_environment.parking import ParkingRegistry
from adx_environment.inference_trigger import (
    InferenceWaitPolicy,
    InferenceWaitTrigger,
)


class TriggerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self.tracker = EnvInflightState()
        self.registry = ParkingRegistry()
        self.pauses = []
        self.trigger = None

    def _make_trigger(self, threshold, pause=None, semaphore=None, **policy_kwargs):
        def default_pause():
            self.pauses.append(threading.current_thread().name)

        self.trigger = InferenceWaitTrigger(
            env_id="test",
            inflight=self.tracker,
            parking=self.registry,
            pause_callable=pause or default_pause,
            loop=self.loop,
            policy=InferenceWaitPolicy(threshold_seconds=threshold, **policy_kwargs),
            pause_semaphore=semaphore,
        )
        self.tracker.set_event_handler(self.trigger.on_inflight_event)
        return self.trigger

    async def test_age_short_of_threshold_blocks_without_firing(self):
        self._make_trigger(threshold=5.0)
        self.tracker.register_inference("r1")  # event -> one evaluation
        self.assertEqual(self.pauses, [])
        await asyncio.sleep(0.05)  # the 5s age timer does not fire
        self.assertEqual(self.pauses, [])
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["evaluations"], 1)
        self.assertEqual(snap["blocked_age"], 1)

    async def test_each_condition_blocks_and_reasons_are_recorded(self):
        self._make_trigger(threshold=0.0)
        self.tracker.ws_opened()
        self.tracker.non_inflight_increment()
        # Registration evaluates with purity blocked (age 0 >= 0 passes).
        self.tracker.register_inference("r1")
        self.assertEqual(self.pauses, [])
        self.assertEqual(self.trigger.metrics.snapshot()["blocked_purity"], 1)
        # Purity zero-crossing re-evaluates; ws still open.
        self.tracker.non_inflight_decrement()
        self.assertEqual(self.pauses, [])
        self.assertEqual(self.trigger.metrics.snapshot()["blocked_ws"], 1)
        # Delivery no longer blocks — a mid-delivery inference
        # stream is exactly what the freeze covers; verify it fires.
        self.tracker.mark_delivered("r1")
        self.assertEqual(self.pauses, [])
        self.tracker.ws_closed()  # last condition clears -> fires
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["blocked_purity"], 1)
        self.assertEqual(snap["blocked_ws"], 1)
        self.assertNotIn("blocked_delivery", snap)  # condition deleted
        self.assertNotIn("blocked_throughput", snap)  # condition disabled

    async def test_fire_on_last_unblock(self):
        self._make_trigger(threshold=0.0)
        self.tracker.ws_opened()
        self.tracker.register_inference("r1")  # blocked on ws
        self.assertEqual(self.pauses, [])
        self.tracker.ws_closed()  # zero-crossing evaluates and fires
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.assertNotEqual(self.pauses[0], threading.main_thread().name)
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["pause_attempt"], 1)
        self.assertEqual(snap["pause_success"], 1)

    async def test_throttled_pause_releases_latches_and_refires_on_next_event(self):
        # Review fix: with every process-wide slot held, the worker's
        # throttled branch must still deliver a terminal outcome — the
        # latches set by _fire_pause are only cleared by an outcome, so a
        # silent return would wedge this trigger in self-pause forever
        # (every later evaluation blocked_precondition, reconnect
        # suppression held).  The throttled outcome releases both latches
        # like a transient failure and retries on the next event.
        semaphore = threading.BoundedSemaphore(2)
        self.assertTrue(semaphore.acquire(blocking=False))
        self.assertTrue(semaphore.acquire(blocking=False))
        self._make_trigger(threshold=0.0, semaphore=semaphore)
        self.tracker.register_inference("r1")  # conditions met -> fire
        await asyncio.sleep(0.05)  # workers ran; throttled outcomes land on the loop
        # With threshold 0 the age timer also re-evaluates on the next tick,
        # so the attempt count here is 1 or 2 depending on thread races —
        # the invariants below are what the fix guarantees, not the count.
        self.assertEqual(self.pauses, [])
        self.assertFalse(self.trigger.in_self_pause)
        self.assertFalse(self.trigger.pause_in_flight)
        throttled_before = self.trigger.metrics.snapshot()["pause_throttled"]
        self.assertGreaterEqual(throttled_before, 1)

        # A slot frees up; the next unblocking event re-fires successfully.
        semaphore.release()
        self.tracker.register_inference("r2")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.assertTrue(self.trigger.in_self_pause)  # success keeps it
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["pause_throttled"], throttled_before)
        self.assertEqual(snap["pause_success"], 1)

    async def test_shared_policy_semaphore_throttles_across_environments(self):
        # Review #3: triggers built from ONE shared policy instance must
        # draw the same pause semaphore, making max_concurrent_pauses the
        # process-wide concurrent-checkpoint cap (one shared policy = one
        # throttle group).  With a single slot: environment A's pause
        # holds it (a blocking pause), environment B's fire is throttled
        # out — and must release its latches cleanly (review #1
        # semantics hold under cross-trigger contention).
        policy = InferenceWaitPolicy(threshold_seconds=0.0, max_concurrent_pauses=1)
        tracker_b = EnvInflightState()
        registry_b = ParkingRegistry()
        release_a = threading.Event()

        def pause_a():
            self.pauses.append("a")
            release_a.wait(timeout=10)  # hold the only slot until released

        trigger_a = InferenceWaitTrigger(
            env_id="a",
            inflight=self.tracker,
            parking=self.registry,
            pause_callable=pause_a,
            loop=self.loop,
            policy=policy,
        )
        self.tracker.set_event_handler(trigger_a.on_inflight_event)

        pauses_b = []

        def pause_b():
            pauses_b.append("b")

        trigger_b = InferenceWaitTrigger(
            env_id="b",
            inflight=tracker_b,
            parking=registry_b,
            pause_callable=pause_b,
            loop=self.loop,
            policy=policy,
        )
        tracker_b.set_event_handler(trigger_b.on_inflight_event)

        self.tracker.register_inference("a1")  # fires; the pause holds the slot
        await asyncio.sleep(0.05)
        self.assertEqual(self.pauses, ["a"])

        tracker_b.register_inference("b1")  # fires too -> must be throttled
        await asyncio.sleep(0.05)
        self.assertEqual(pauses_b, [])
        self.assertFalse(trigger_b.in_self_pause)
        self.assertFalse(trigger_b.pause_in_flight)
        self.assertGreaterEqual(trigger_b.metrics.snapshot()["pause_throttled"], 1)

        release_a.set()  # a completes and frees the slot
        await asyncio.sleep(0.05)
        self.assertGreaterEqual(trigger_a.metrics.snapshot()["pause_success"], 1)

        tracker_b.register_inference("b2")  # next event re-fires; slot is free
        await asyncio.sleep(0.05)
        self.assertEqual(pauses_b, ["b"])

    async def test_self_pause_suspends_until_resume_completes(self):
        self._make_trigger(threshold=0.0)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.assertTrue(self.trigger.in_self_pause)
        # A second eligible wait exists but evaluation is suspended.
        self.tracker.register_inference("r2")
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.pauses), 1)
        self.assertGreaterEqual(
            self.trigger.metrics.snapshot()["blocked_precondition"], 1
        )
        # The exit itself never re-fires (terminal states are not
        # triggers): r2 gets its pause from its own next event — the
        # age timer (threshold 0) is scheduled by the exit's re-arm
        # path in real wiring; here the registration of r3 drives it.
        self.trigger.exit_self_pause()
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.pauses), 1, "exit re-fired for r2")
        self.tracker.register_inference("r3")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 2)
        snap = self.trigger.metrics.snapshot()
        self.assertGreaterEqual(snap["pause_success"], 2)
        self.assertGreaterEqual(snap["self_pause_count"], 2)

    async def test_conflict_is_recorded_silently(self):
        def conflict_pause():
            raise RuntimeError("HTTP 409 Conflict: environment state")

        self._make_trigger(threshold=0.0, pause=conflict_pause)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        snap = self.trigger.metrics.snapshot()
        # Contract: every attempt results in a Conflict record (the pending
        # age timer may re-evaluate once after the conflict clears the
        # self-pause), no attempt ever succeeds and none spins further.
        self.assertGreaterEqual(snap["pause_conflict"], 1)
        self.assertEqual(snap["pause_conflict"], snap["pause_attempt"])
        self.assertEqual(snap["pause_failure"], 0)
        self.assertFalse(self.trigger.in_self_pause)
        self.assertEqual(self.pauses, [])
        await asyncio.sleep(0.1)  # settle: no further attempts appear
        self.assertEqual(
            self.trigger.metrics.snapshot()["pause_attempt"],
            snap["pause_attempt"],
        )

    async def test_budget_blocks_when_registry_over_limit(self):
        self._make_trigger(threshold=0.0)
        # An empty registry always passes the budget gate (0 <= limit), so
        # the test must hold real bytes before tightening the limit.
        entry = self.registry.create(b"", "test")
        entry.open_buffer().extend(b"x" * 10)
        self.registry.total_bytes_limit = 5
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.1)
        self.assertEqual(self.pauses, [])
        self.assertGreaterEqual(self.trigger.metrics.snapshot()["blocked_budget"], 1)

    async def test_session_reset_clears_the_age_basis(self):
        self._make_trigger(threshold=5.0)
        self.tracker.register_inference("r1")  # blocked_age (age < 5)
        self.tracker.reset_session()  # SESSION_RESET cancels the timer
        await asyncio.sleep(0.1)
        self.assertEqual(self.pauses, [])
        self.assertEqual(self.trigger.metrics.snapshot()["blocked_age"], 2)

    async def test_unknown_outcome_keeps_suppression_then_reconciles(self):
        # Review P2-1: the pause RPC timed out mid-checkpoint; the server
        # may still settle it.  The trigger must NOT clear the self-pause
        # (that would re-fire with a new operation identity); the status
        # poll reconciles — Running means the pause never landed.
        class UnknownOutcome(RuntimeError):
            code = "OUTCOME_UNKNOWN"
            outcome = "unknown"

        calls = []

        def unknown_then_success():
            calls.append(1)
            if len(calls) == 1:
                raise UnknownOutcome(
                    "environment pause failed after 3 attempts "
                    "(requestId=abc): HTTP 504 Gateway Timeout"
                )
            self.pauses.append(threading.current_thread().name)

        self._make_trigger(threshold=0.0, pause=unknown_then_success)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        snap = self.trigger.metrics.snapshot()
        self.assertGreaterEqual(snap["pause_unknown"], 1)
        self.assertEqual(snap["pause_conflict"], 0)
        self.assertEqual(snap["pause_failure"], 0)
        self.assertEqual(self.pauses, [])
        # The suppression holds: the outcome is unobservable.
        self.assertTrue(self.trigger.in_self_pause)
        # Reconciliation: the poll observes Running (the pause never
        # landed) and adopts the external-resume exit.  The exit itself
        # stays silent — no NEW in-flight fact arrived, so no pause may
        # fire from a lifecycle terminal (the original exit->evaluate
        # re-fired here; the principle forbids it).  A later SUCCESS
        # pause needs its own registration event.
        self.trigger.exit_self_pause()
        await asyncio.sleep(0.1)
        self.assertFalse(self.trigger.in_self_pause)
        self.assertEqual(len(self.pauses), 0)
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["pause_unknown"], 1)
        self.assertEqual(snap["pause_success"], 0)
        self.tracker.register_inference("r2")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["pause_success"], 1)

    async def test_exit_self_pause_never_fires_the_pending_wait(self):
        # Invariant (minefield #5, the principle): evaluation is triggered
        # only by NEW in-flight facts — never by the terminal states of
        # old ones.  The exit itself must not re-evaluate: the wait that
        # survives the exit (r1) is exactly the one the resume just saved,
        # and its ledger entry is still age-eligible — a snapshot-style
        # re-evaluation would fire a second checkpoint milliseconds after
        # Running was observed (review P1, the original incident).
        self._make_trigger(threshold=0.0)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.assertTrue(self.trigger.in_self_pause)
        # The wait stays on the ledger (still being delivered) while the
        # environment resumes: the exit must leave it alone.
        self.trigger.exit_self_pause()
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.pauses), 1, "exit re-fired the saved wait")
        self.assertFalse(self.trigger.in_self_pause)
        snap = self.trigger.metrics.snapshot()
        self.assertEqual(snap["pause_attempt"], 1)

    async def test_delivery_completion_never_fires_a_new_pause(self):
        # Invariant, delivery terminal: a completed collection is the
        # old fact's terminal state — retiring it must not fire a new
        # checkpoint for whatever else is on the ledger (the age timer
        # and the next registration remain the only legal triggers).
        self._make_trigger(threshold=0.0)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.trigger.exit_self_pause()
        # r1 finishes delivering: INFERENCE_COMPLETED evaluates, but the
        # r1 ledger is empty at that point (its own retirement precedes)
        # — no second pause may fire from this terminal.
        self.tracker.complete_inference("r1")
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.pauses), 1, "completion fired a second pause")

    async def test_new_registration_is_the_legal_trigger(self):
        # Invariant, the legal half: a NEW inference registration arriving
        # with conditions met fires the pause — this is the only trigger
        # the feature may ever act on for future work.
        self._make_trigger(threshold=0.0)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        self.trigger.exit_self_pause()
        self.tracker.register_inference("r2")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 2, "new registration did not fire")

    async def test_throughput_condition_removed_fires_even_with_high_rate(self):
        # The throughput condition is disabled — freezing through
        # the generation period means healthily flowing streams freeze too.
        # A trigger with the default policy fires regardless of any rate
        # an observer could report (the knobs no longer exist).
        self._make_trigger(threshold=0.0)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        snap = self.trigger.metrics.snapshot()
        self.assertNotIn("blocked_throughput", snap)


class PolicyValidationTests(unittest.TestCase):
    """Construction is the trust boundary for the policy knobs."""

    def test_negative_threshold_is_rejected(self):
        for bad in (-1, -0.001):
            with self.assertRaises(ValueError):
                InferenceWaitPolicy(threshold_seconds=bad)

    def test_non_finite_threshold_is_rejected(self):
        for bad in (float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                InferenceWaitPolicy(threshold_seconds=bad)

    def test_non_numeric_threshold_is_rejected(self):
        for bad in (True, "5", None):
            with self.assertRaises(ValueError):
                InferenceWaitPolicy(threshold_seconds=bad)

    def test_zero_and_small_positive_thresholds_are_valid(self):
        # 0 is the deliberate always-eligible smoke value; 0.001 the
        # sub-timer-resolution value that must behave like 0.
        for good in (0, 0.0, 0.001, 0.2, 1800, 1800.0):
            InferenceWaitPolicy(threshold_seconds=good)

    def test_invalid_max_concurrent_pauses_is_rejected(self):
        # 0 never grants the semaphore (the feature silently never pauses),
        # negatives raise only on first use, bools are sneaky ints, floats
        # fail the semaphore constructor.  All rejected at construction.
        for bad in (0, -1, True, False, 1.0, 2.5, "2", None):
            with self.assertRaises(ValueError):
                InferenceWaitPolicy(max_concurrent_pauses=bad)

    def test_positive_max_concurrent_pauses_is_valid(self):
        for good in (1, 2, 64):
            InferenceWaitPolicy(max_concurrent_pauses=good)

    def test_invalid_rescue_window_is_rejected(self):
        # negative / NaN reads as "never keep" on every comparison, inf pins
        # the response forever.  Reject at construction.
        for bad in (-1, -0.001, float("nan"), float("inf"), True, "30", None):
            with self.assertRaises(ValueError):
                InferenceWaitPolicy(rescue_window_seconds=bad)

    def test_non_negative_rescue_window_is_valid(self):
        for good in (0, 0.0, 0.001, 30, 30.0):
            InferenceWaitPolicy(rescue_window_seconds=good)


class SubMillisecondThresholdTests(unittest.IsolatedAsyncioTestCase):
    """A tiny positive threshold behaves like zero: eligibility on the
    first evaluation, no timer-resolution weirdness.
    """

    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self.tracker = EnvInflightState()
        self.registry = ParkingRegistry()
        self.pauses = []

    def _make_trigger(self, threshold):
        trigger = InferenceWaitTrigger(
            env_id="tiny",
            inflight=self.tracker,
            parking=self.registry,
            pause_callable=lambda: self.pauses.append("p"),
            loop=self.loop,
            policy=InferenceWaitPolicy(threshold_seconds=threshold),
        )
        self.tracker.set_event_handler(trigger.on_inflight_event)
        return trigger

    async def test_sub_millisecond_threshold_eligible_immediately(self):
        # Contract: a tiny positive threshold becomes age-eligible almost
        # immediately — the registration's synchronous evaluation still
        # sees age ~0 < threshold (one blocked_age is the correct first
        # beat of the event model), and the age timer armed at
        # registration fires within the threshold, so the pause lands
        # well inside 50 ms.  The pathology to guard against is a timer
        # that never fires or an evaluation that never re-arms.
        trigger = self._make_trigger(threshold=0.001)
        self.tracker.register_inference("r1")  # event -> evaluation
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.pauses), 1)
        snap = trigger.metrics.snapshot()
        self.assertGreaterEqual(snap.get("evaluations", 0), 2)
        self.assertLessEqual(snap.get("blocked_age", 0), 1)

    async def test_age_timer_arms_for_small_threshold(self):
        # The arming path (oldest + threshold - now) must clamp to 0
        # and fire, not cancel or overflow.
        self._make_trigger(threshold=0.001)
        self.tracker.register_inference("r1")
        await asyncio.sleep(0.3)
        self.assertEqual(len(self.pauses), 1)


if __name__ == "__main__":
    unittest.main()
