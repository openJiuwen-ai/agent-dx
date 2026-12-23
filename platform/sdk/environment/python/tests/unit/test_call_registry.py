"""Unit tests for the call registry (settlement and watchdog rules).

Pure-logic tests with an injected clock; the parking registry is real but
small.  Settlement sources after the receipt-channel retirement: the
stream-completion window (settle delivered — immediate) and the
solidify-anchored TTL watchdog (bounded — the only clock still running
when every signal channel is dead).  A local ``settle(False)`` exists
solely for the oversize eviction (the entry is already gone).
"""

import unittest
from typing import Optional

from adx_environment.call_registry import CallRecord, CallRegistry
from adx_environment.parking import ParkingRegistry, call_key


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _Scheduler:
    """Records what the registry reports and stands in for the loop timer.

    The registry reports, after every change, the earliest time at which
    something expires.  This scheduler keeps the latest report as its one
    timer; tests advance the clock and fire whatever is due — no real
    waiting.
    """

    def __init__(self, clock: "_Clock") -> None:
        self.clock = clock
        self.registry: CallRegistry = None  # type: ignore[assignment]
        self.deadline: Optional[float] = None

    def arm(self, deadline: Optional[float]) -> None:
        self.deadline = deadline

    def delay(self) -> Optional[float]:
        return None if self.deadline is None else self.deadline - self.clock.now

    def fire_due(self) -> bool:
        """Run the timer if its time has come (as the event loop would)."""
        if self.deadline is None or self.deadline > self.clock.now:
            return False
        self.deadline = None
        self.registry.sweep()
        return True


class CallRegistrySelfExpiryTests(unittest.TestCase):
    """The watchdog runs on its own timer, not only when traffic arrives."""

    def setUp(self):
        self.clock = _Clock()
        self.parking = ParkingRegistry()
        self.scheduler = _Scheduler(self.clock)

    def _registry(self, caller_wait_limit=None, tunnel_expected=None) -> CallRegistry:
        registry = CallRegistry(
            self.parking, rescue_window_seconds=30.0, clock=self.clock,
            arm_expiry=self.scheduler.arm, caller_wait_limit=caller_wait_limit,
            tunnel_expected=tunnel_expected,
        )
        self.scheduler.registry = registry
        registry.tunnel_up()  # connected, unless a test says otherwise
        return registry

    def _solidified_call(self, registry: CallRegistry, call_id: str = "a") -> CallRecord:
        key = call_key(call_id)
        self.parking.create(key, "env-1")
        record = registry.register(call_id, key, self.parking.lookup(key))
        self.parking.solidify(key, 200, (), b"response-bytes")
        registry.mark_solidified(record)
        return record

    def test_expired_bytes_are_released_without_new_traffic(self):
        # Review P2: a single-frame response settles only through the
        # watchdog, and the watchdog ran only on a new request — so the
        # record, the parking entry and its bytes outlived the window for as
        # long as no traffic arrived.  The registry now arms its own timer.
        registry = self._registry()
        self._solidified_call(registry)
        self.assertEqual(len(self.parking), 1)
        self.assertEqual(self.scheduler.delay(), 30.0)
        self.clock.advance(29.0)
        self.assertFalse(self.scheduler.fire_due())  # not due yet
        self.assertEqual(len(registry), 1)
        self.clock.advance(1.5)  # 30.5 s after the response
        self.assertTrue(self.scheduler.fire_due())  # the timer fires; no request arrives
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)
        self.assertEqual(self.parking.total_bytes, 0)
        self.assertIsNone(self.scheduler.deadline, "timer still armed with nothing to expire")

    def test_delivery_progress_moves_the_expiry(self):
        registry = self._registry()
        record = self._solidified_call(registry)
        self.clock.advance(20.0)
        registry.touch_delivery(record)  # delivery made progress
        self.assertEqual(self.scheduler.delay(), 30.0, "expiry not re-anchored to the progress")
        self.clock.advance(25.0)  # 45 s after the response: past the original deadline
        registry.sweep()  # an early timer (or a request) re-evaluates
        self.assertEqual(len(registry), 1, "a live delivery expired although it made progress")
        self.assertEqual(len(self.parking), 1)
        self.clock.advance(6.0)  # no further progress: the window closes
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)

    def test_timer_follows_the_earliest_expiry_then_the_next(self):
        registry = self._registry()
        self._solidified_call(registry, "early")
        self.clock.advance(10.0)
        self._solidified_call(registry, "late")
        self.assertEqual(self.scheduler.delay(), 20.0)  # the earlier call: 30 s after it began
        self.clock.advance(20.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertIsNone(registry.lookup("early"))
        self.assertIsNotNone(registry.lookup("late"))
        self.assertEqual(self.scheduler.delay(), 9.5)  # re-armed for the later call
        self.clock.advance(9.6)
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)

    def test_fully_sent_response_expires_even_while_the_tunnel_is_down(self):
        # Review P2 names the partition case too: with the tunnel down no
        # request or announcement ever triggers a sweep.  A response that
        # left as one whole frame is fully delivered — nothing waits for it
        # — so it expires on time regardless of the tunnel.
        registry = self._registry()
        record = self._solidified_call(registry)
        record.delivery_started = True  # sent as a single frame
        registry.tunnel_down()
        self.clock.advance(30.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)

    def test_undelivered_response_waits_for_the_tunnel(self):
        # Its counterpart: a collected response that could not be delivered
        # (the tunnel dropped first) must survive an outage of any length,
        # because execd may still be waiting for it.  Once the tunnel is
        # back it starts a fresh window.
        registry = self._registry()
        self._solidified_call(registry, "unsent")
        streamed = self._solidified_call(registry, "streamed")
        streamed.delivery_started = True
        streamed.response_state = {"credits": None}  # a stream in progress
        registry.tunnel_down()
        self.clock.advance(500.0)
        registry.sweep()
        self.assertIsNotNone(registry.lookup("unsent"), "expired while it could not be delivered")
        self.assertIsNotNone(registry.lookup("streamed"), "expired mid-delivery during an outage")
        self.assertEqual(len(self.parking), 2)
        registry.tunnel_up()
        self.clock.advance(29.0)
        registry.sweep()
        self.assertEqual(len(registry), 2, "did not start a fresh window after the outage")
        self.clock.advance(1.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)

    def test_undelivered_call_is_released_once_the_tunnel_stayed_away_too_long(self):
        # The bound on "wait for the tunnel": an undelivered call is kept
        # through an outage for one caller's wait limit, then released even
        # if the tunnel never comes back.  The answer here is complete when
        # the tunnel drops, so the limit runs from that moment.
        registry = self._registry(caller_wait_limit=600.0)
        self._solidified_call(registry)
        registry.tunnel_down()
        self.assertEqual(self.scheduler.delay(), 600.0, "timer not aimed at the caller's limit")
        self.clock.advance(30.5)  # the ordinary window: no match for an outage
        self.assertFalse(self.scheduler.fire_due())
        self.clock.advance(568.0)  # 598.5 s after the answer became undeliverable
        registry.sweep()
        self.assertEqual(len(registry), 1, "released before the limit had passed")
        self.clock.advance(2.0)  # 600.5 s: one whole limit without the tunnel
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)
        self.assertIsNone(self.scheduler.deadline)

    def test_the_keep_window_starts_when_the_answer_becomes_undeliverable(self):
        # Review P1: execd gives a wait that expired during a checkpoint a
        # fresh budget once the environment is restored, so "request arrival
        # + limit" cannot establish that the caller is gone.  An answer is
        # kept for one whole limit once it is complete AND the tunnel is
        # down, counted from whichever came last.  A slow answer therefore
        # keeps its full window although the request arrived long before.
        registry = self._registry(caller_wait_limit=600.0)
        key = call_key("slow")
        self.parking.create(key, "env-1")
        record = registry.register("slow", key, self.parking.lookup(key))
        self.clock.advance(590.0)  # the upstream takes its time
        self.parking.solidify(key, 200, (), b"response-bytes")
        registry.mark_solidified(record)
        registry.tunnel_down()
        self.assertEqual(self.scheduler.delay(), 600.0, "window not counted from the answer")
        self.clock.advance(599.0)  # 1189 s after the request, 599 s after the answer
        self.assertFalse(self.scheduler.fire_due())
        self.assertEqual(len(registry), 1)
        self.clock.advance(1.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)
        self.assertEqual(len(self.parking), 0)

    def test_the_keep_window_restarts_when_the_tunnel_drops_mid_delivery(self):
        # The other order: the answer was complete and being delivered when
        # the tunnel dropped.  What is left of it gets its whole window from
        # the drop, not the remainder of one that started earlier.
        registry = self._registry(caller_wait_limit=600.0)
        record = self._solidified_call(registry)
        record.delivery_started = True
        record.response_state = {"credits": None}  # a stream in progress
        self.clock.advance(500.0)  # delivered slowly, with progress all along
        registry.touch_delivery(record)
        registry.tunnel_down()
        self.assertEqual(self.scheduler.delay(), 600.0, "window not restarted at the drop")
        self.clock.advance(599.0)
        self.assertFalse(self.scheduler.fire_due())
        self.assertEqual(len(registry), 1)
        self.clock.advance(1.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertEqual(len(registry), 0)

    def test_the_answer_is_kept_while_our_own_pause_is_being_released(self):
        # The SDK's own pause is lifted for this very answer: the tunnel is
        # coming back because of it.  Releasing the answer on a timer while
        # that release is still running would drop the answer the resume is
        # about to deliver.  While it is held the answer must also leave the
        # clock alone — an expired deadline reported to the tunnel would
        # otherwise spin the timer at zero delay.
        held = {"on": True}
        registry = self._registry(
            caller_wait_limit=600.0, tunnel_expected=lambda: held["on"]
        )
        self._solidified_call(registry)
        registry.tunnel_down()
        self.clock.advance(600.5)
        self.assertEqual(
            registry.sweep(), [],
            "answer released while the tunnel was being brought back for it",
        )
        self.assertEqual(len(registry), 1)
        self.assertEqual(len(self.parking), 1)
        self.assertIsNone(
            self.scheduler.delay(),
            "a held answer still armed a deadline and would spin the timer",
        )
        held["on"] = False
        registry.refresh_expiry()  # the tunnel re-evaluates once the pause is over
        self.assertEqual(registry.sweep(), ["a"])
        self.assertEqual(len(registry), 0)

    def test_a_held_answer_does_not_delay_other_entries(self):
        # The hold applies to the answer the tunnel is coming back for, not
        # to everything else: an unrelated idle entry keeps expiring on its
        # own window while the other one is held.
        held = {"on": True}
        registry = self._registry(
            caller_wait_limit=10.0, tunnel_expected=lambda: held["on"]
        )
        other = self._solidified_call(registry, "other")
        other.delivery_started = True  # fully sent: window-ruled, not held
        self._solidified_call(registry, "held")
        registry.tunnel_down()
        # The held answer's keep deadline (10 s) is sooner than the other
        # entry's window (30 s); while held it is left out, so the earliest
        # expiry is the other entry's window — not the held answer's.
        self.assertEqual(self.scheduler.delay(), 30.0)
        self.clock.advance(30.5)
        self.assertTrue(self.scheduler.fire_due())
        self.assertIsNone(registry.lookup("other"), "the idle entry did not expire")
        self.assertIsNotNone(registry.lookup("held"), "the held answer was released")

    def test_a_dropped_call_is_remembered_until_execd_leaves_it_out(self):
        # Review P1: execd may still replay the id of a call whose answer the
        # SDK dropped (a restore re-armed its wait).  The id stays on record
        # so that the replay is answered with an error instead of a second
        # upstream call — until execd's list after a reconnect leaves it
        # out: nothing waits for the call then, so nothing can replay it.
        registry = self._registry(caller_wait_limit=600.0)
        self._solidified_call(registry)
        registry.tunnel_down()
        self.clock.advance(600.5)
        self.assertEqual(registry.sweep(), ["a"])
        self.assertEqual(len(registry), 0)  # the answer itself is gone
        self.assertEqual(len(self.parking), 0)
        self.assertTrue(registry.is_dropped("a"))
        registry.tunnel_up()
        registry.tunnel_down()  # the connection ended before execd was heard
        self.assertTrue(registry.is_dropped("a"), "forgotten before execd was heard")
        registry.tunnel_up()
        registry.announced(["a"])  # execd still waits for the call
        registry.tunnel_down()
        self.assertTrue(registry.is_dropped("a"), "forgotten while execd still waits for it")
        registry.tunnel_up()
        registry.announced([])  # the error answer ended execd's wait for it
        registry.tunnel_down()
        self.assertFalse(registry.is_dropped("a"))

    def test_a_collected_answer_is_released_when_execd_reports_the_caller_gone(self):
        # Confirmed caller termination: once the tunnel is back, execd
        # refuses the begin of an answer nobody waits for any more.  That
        # answer is released at once instead of by the window; a collection
        # still running is left alone.
        registry = self._registry()
        self._solidified_call(registry, "collected")
        key = call_key("collecting")
        self.parking.create(key, "env-1")
        registry.register("collecting", key, self.parking.lookup(key))
        registry.caller_gone("collected")
        registry.caller_gone("collecting")
        registry.caller_gone("unknown")  # nothing is registered under it
        self.assertIsNone(registry.lookup("collected"))
        self.assertIsNotNone(registry.lookup("collecting"))
        self.assertEqual(len(self.parking), 1)

    def test_sweep_names_only_the_calls_released_because_the_caller_gave_up(self):
        # The tunnel stops the delivery of exactly these calls — nothing can
        # receive their response any more — so the sweep names them.  A call
        # released by the ordinary window is not named: its delivery may
        # still be making progress towards a slow caller.
        registry = self._registry(caller_wait_limit=600.0)
        self._solidified_call(registry, "gone")
        self._solidified_call(registry, "waiting")
        registry.tunnel_down()
        self.clock.advance(30.5)  # past the window: neither expires during the outage
        self.assertEqual(registry.sweep(), [])
        self.clock.advance(570.0)  # 600.5 s without the tunnel: both are released
        self.assertEqual(sorted(registry.sweep()), ["gone", "waiting"])
        self.assertEqual(len(registry), 0)
        registry.tunnel_up()
        self._solidified_call(registry, "slow-caller")
        self.clock.advance(30.5)
        self.assertEqual(registry.sweep(), [], "a window expiry was named as an abandoned call")

    def test_nothing_to_expire_means_no_timer(self):
        registry = self._registry()
        key = call_key("collecting")
        self.parking.create(key, "env-1")
        registry.register("collecting", key, self.parking.lookup(key))
        self.assertIsNone(self.scheduler.deadline, "a collecting call never expires")
        self._solidified_call(registry)
        self.assertIsNotNone(self.scheduler.deadline)
        registry.settle("a", True)  # delivered and released: nothing left to expire
        self.assertIsNone(self.scheduler.deadline)
        self.assertEqual(len(registry), 1)  # the collecting call is untouched
        registry.clear()
        self.assertEqual(len(registry), 0)


class CallRegistrySettlementTests(unittest.TestCase):
    def setUp(self):
        self.clock = _Clock()
        self.parking = ParkingRegistry()
        self.registry = CallRegistry(self.parking, clock=self.clock)
        self.registry.tunnel_up()  # connected, unless a test says otherwise
        self.fp = call_key("call-1")
        self.parking.create(self.fp, "env-1")
        self.parking.solidify(self.fp, 200, (), b"resp")

    def _register(self, *call_ids):
        entry = self.parking.lookup(self.fp)
        for call_id in call_ids:
            self.registry.register(call_id, self.fp, entry)

    def test_record_on_solidified_entry_is_born_solidified(self):
        # Ghost re-freeze guard (review P1): a record born COLLECTING is
        # indistinguishable from a live upstream collection — the
        # session-drop restore sweeps state==COLLECTING records into the age
        # ledger, so an idle environment would re-pause on the next
        # disconnect over a record that no task ever completes.  A record
        # registered against an entry that is already solidified has no
        # collection behind it: it must be born SOLIDIFIED so it never
        # enters that sweep.
        entry = self.parking.lookup(self.fp)
        record = self.registry.register("late-1", self.fp, entry)
        self.assertEqual(
            record.state, "solidified",
            "record on a solidified entry must be born SOLIDIFIED, not COLLECTING",
        )
        # And the sweep the restore path runs must not see it as collecting:
        collecting = [
            r for r in self.registry.iter_collecting()
        ]
        self.assertNotIn(record, collecting)

    def _solidify_records(self):
        # The watchdog only settles SOLIDIFIED records.
        for record in list(self.registry._records.values()):  # pylint: disable=protected-access
            self.registry.mark_solidified(record)

    def test_dead_peer_holds_entry_until_its_watchdog_expires(self):
        # R2-4 successor: coalesced callers, A's harness dies (no signal
        # ever comes for it), B delivers.  B's completion window must not
        # consume the entry — A may retry inside the window and rides the
        # cache (no second upstream billing); the watchdog releases it.
        self._register("a", "b")
        self._solidify_records()
        self.registry.settle("b", True)  # B's completion window
        self.assertEqual(len(self.parking), 1, "entry consumed under a dead peer")
        self.registry.sweep()  # inside the window: still retained
        self.assertEqual(len(self.parking), 1)
        self.clock.advance(30.1)
        self.registry.sweep()  # A's watchdog expires
        self.assertEqual(len(self.parking), 0, "watchdog never released the entry")

    def test_watchdog_expiry_spares_entry_with_live_collecting_peer(self):
        # R2-4 follow-up: A's watchdog expires while B is still COLLECTING.
        # The sweep must not evict the entry out from under the live peer —
        # a matching request would miss the in-progress entry and start a
        # second upstream inference, and the collector's later solidify
        # would write into the removed entry.
        #
        # Birth-state note (ghost-re-freeze fix): a record born on a
        # SOLIDIFIED entry is itself born SOLIDIFIED (a cache replay).  B
        # must therefore be registered while the entry is still
        # IN_PROGRESS (its real collection is running) — the state a live
        # coalesced waiter actually has — before the entry solidifies.
        entry = self.parking.lookup(self.fp)
        # Re-open the entry as IN_PROGRESS: setUp solidified it; B is a
        # live collector of a fresh (not-yet-solidified) run.
        record_a = self.registry.register("a", self.fp, entry)
        self.registry.mark_solidified(record_a)
        # B joins while upstream is still running: born COLLECTING on an
        # in-progress registration is expressed by constructing the record
        # before the entry solidified — simulate by direct state (the
        # registry API registers hits; B is the original collector whose
        # record predates solidification).
        record_b = self.registry.register("b", self.fp, entry)
        record_b.state = "collecting"  # B's collection is genuinely live
        self.clock.advance(30.1)
        self.registry.sweep()  # A settles by GC; B holds the entry
        self.assertEqual(
            len(self.parking), 1,
            "expired watchdog evicted an entry with a live attached call",
        )
        self.assertIsNotNone(self.parking.lookup(self.fp), "entry removed under B")
        # B finishes and delivers: the entry is freed by its completion.
        self.registry.mark_solidified(record_b)
        self.registry.settle("b", True)
        self.assertEqual(
            len(self.parking), 0,
            "entry never released after the live peer settled",
        )

    def test_oversize_eviction_settles_failed_without_touching_others(self):
        # The only local settle(False): the oversize eviction lost THIS
        # caller's cache mid-flight (the entry is already gone on its
        # fingerprint; a sibling fingerprint must be untouched).
        self._register("a")
        self._solidify_records()
        self.registry.settle("a", False)
        self.assertEqual(len(self.registry), 0, "record not settled")
        # No consume fired on the shared fingerprint: nothing to release
        # through the failed path — the watchdog owns release.
        self.registry.sweep()
        self.clock.advance(30.1)
        self.registry.sweep()
        self.assertEqual(len(self.parking), 0)

    def test_all_delivered_consumes_immediately(self):
        # Contract unchanged: every attached call settled delivered →
        # the cache is freed right away.
        self._register("a", "b")
        self.registry.settle("a", True)
        self.registry.settle("b", True)
        self.assertEqual(len(self.parking), 0, "entry not consumed after all-delivered")

    def test_settle_is_idempotent_for_replayed_completion_windows(self):
        # Window frames can be replayed after reconnects; a duplicate
        # settlement must be a no-op (including the consume decision).
        self._register("a")
        self.registry.settle("a", True)
        consumed = len(self.parking) == 0
        record = self.registry.settle("a", True)
        self.assertIsNone(record)
        self.assertEqual(consumed, len(self.parking) == 0)

    def test_touch_delivery_reanchors_the_watchdog(self):
        # Delivery progress (the begin went out / window activity)
        # restarts the window: a slow restore burns most of the anchor
        # while waiting; the tail gets a full window.
        self._register("a")
        self._solidify_records()
        self.clock.advance(29.0)
        self.registry.touch_delivery(self.registry.lookup("a"))
        self.clock.advance(1.5)  # past the original solidify+30
        self.registry.sweep()
        self.assertEqual(len(self.parking), 1, "re-anchor did not extend the window")
        self.clock.advance(29.0)
        self.registry.sweep()
        self.assertEqual(len(self.parking), 0, "re-anchored window never closed")


if __name__ == "__main__":
    unittest.main()
