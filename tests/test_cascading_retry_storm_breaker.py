import contextlib
import io
import json
import unittest
from cascading_retry_storm_breaker import (
    BreakerError,
    BreakerPolicy,
    CallContext,
    CascadingStormBreaker,
    CircuitState,
    RejectReason,
)
from cascading_retry_storm_breaker.cli import main


class TestCascadingRetryStormBreaker(unittest.TestCase):
    def test_admits_normal_call_and_computes_exponential_backoff(self):
        breaker = CascadingStormBreaker(BreakerPolicy(base_backoff_s=0.5, max_backoff_s=4.0))
        d0 = breaker.before_call(CallContext("t1", "a", "b", ("a",), retry_attempt=0), now=10.0)
        d1 = breaker.before_call(CallContext("t1", "a", "b", ("a",), retry_attempt=1), now=11.0)
        d2 = breaker.before_call(CallContext("t1", "a", "b", ("a",), retry_attempt=2), now=12.0)
        self.assertTrue(d0.allowed and d1.allowed and d2.allowed)
        self.assertEqual(d0.retry_after_s, 0.0)
        self.assertEqual(d1.retry_after_s, 0.5)
        self.assertEqual(d2.retry_after_s, 1.0)

    def test_blocks_cycle_and_max_hop_depth(self):
        breaker = CascadingStormBreaker(BreakerPolicy(max_hop_depth=3))
        cyc = breaker.before_call(CallContext("t1", "b", "a", ("a", "b")), now=10.0)
        self.assertFalse(cyc.allowed)
        self.assertEqual(cyc.reason, RejectReason.CYCLE_DETECTED)

        deep = breaker.before_call(CallContext("t1", "c", "d", ("a", "b", "c")), now=10.0)
        self.assertFalse(deep.allowed)
        self.assertEqual(deep.reason, RejectReason.MAX_HOP_DEPTH)

    def test_enforces_fanout_and_retry_budget(self):
        breaker = CascadingStormBreaker(BreakerPolicy(max_fanout=2, max_retries_per_edge=1))
        self.assertTrue(breaker.before_call(CallContext("t1", "a", "b", ("a",), retry_attempt=1), now=1.0).allowed)
        exhausted = breaker.before_call(CallContext("t1", "a", "b", ("a",), retry_attempt=1), now=2.0)
        self.assertEqual(exhausted.reason, RejectReason.RETRY_BUDGET_EXHAUSTED)

        self.assertTrue(breaker.before_call(CallContext("t1", "a", "c", ("a",)), now=3.0).allowed)
        fanout = breaker.before_call(CallContext("t1", "a", "d", ("a",)), now=4.0)
        self.assertEqual(fanout.reason, RejectReason.FANOUT_EXCEEDED)

    def test_circuit_trips_open_transitions_half_open_and_recovers(self):
        breaker = CascadingStormBreaker(
            BreakerPolicy(failure_threshold=2, cooldown_s=10.0, half_open_success_threshold=2)
        )
        ctx = CallContext("t2", "planner", "tool-x", ("planner",))
        for t in (100.0, 101.0):
            self.assertTrue(breaker.before_call(ctx, now=t).allowed)
            breaker.record_outcome(ctx, success=False, now=t + 0.1)

        blocked = breaker.before_call(ctx, now=105.0)
        self.assertFalse(blocked.allowed)
        self.assertEqual(blocked.reason, RejectReason.CIRCUIT_OPEN)
        self.assertEqual(blocked.circuit_state, CircuitState.OPEN)

        # After cooldown -> HALF_OPEN -> 2 successes -> CLOSED
        p1 = breaker.before_call(ctx, now=112.0)
        self.assertTrue(p1.allowed)
        self.assertEqual(p1.circuit_state, CircuitState.HALF_OPEN)
        breaker.record_outcome(ctx, success=True, now=112.2)

        p2 = breaker.before_call(ctx, now=113.0)
        self.assertTrue(p2.allowed)
        snap = breaker.record_outcome(ctx, success=True, now=113.2)
        self.assertEqual(snap.state, CircuitState.CLOSED)

    def test_half_open_failure_reopens_circuit(self):
        breaker = CascadingStormBreaker(BreakerPolicy(failure_threshold=1, cooldown_s=5.0))
        ctx = CallContext("t3", "p", "q", ("p",))
        breaker.before_call(ctx, now=10.0)
        breaker.record_outcome(ctx, success=False, now=10.1)
        self.assertTrue(breaker.before_call(ctx, now=16.0).allowed)
        snap = breaker.record_outcome(ctx, success=False, now=16.1)
        self.assertEqual(snap.state, CircuitState.OPEN)

    def test_invalid_policy_or_context_raises_breaker_error(self):
        with self.assertRaises(BreakerError):
            CascadingStormBreaker(BreakerPolicy(max_hop_depth=0))
        with self.assertRaises(BreakerError):
            CascadingStormBreaker().before_call(CallContext("", "a", "b"))

    def test_cli_demo_mode(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["events"][2]["decision"]["reason"], "circuit_open")
        self.assertEqual(data["events"][3]["decision"]["circuit_state"], "half_open")
