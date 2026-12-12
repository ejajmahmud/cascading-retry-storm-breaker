"""Core OWASP ASI08 multi-agent cascading-failure circuit breaker and retry governor."""
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class BreakerError(ValueError):
    """Raised when circuit breaker policy or call context parameters are invalid."""


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class RejectReason(str, Enum):
    NONE = "none"
    MAX_HOP_DEPTH = "max_hop_depth"
    CYCLE_DETECTED = "cycle_detected"
    FANOUT_EXCEEDED = "fanout_exceeded"
    RETRY_BUDGET_EXHAUSTED = "retry_budget_exhausted"
    CIRCUIT_OPEN = "circuit_open"
    HALF_OPEN_SATURATED = "half_open_saturated"


@dataclass
class BreakerPolicy:
    """Configuration governing multi-agent delegation depth, fan-out, retries, and circuit trips."""

    max_hop_depth: int = 4
    max_fanout: int = 16
    max_retries_per_edge: int = 2
    failure_threshold: int = 3
    cooldown_s: float = 30.0
    half_open_success_threshold: int = 2
    half_open_max_probes: int = 2
    base_backoff_s: float = 0.5
    max_backoff_s: float = 8.0

    def validate(self) -> None:
        if self.max_hop_depth < 1 or self.max_fanout < 1:
            raise BreakerError("max_hop_depth and max_fanout must be >= 1")
        if self.max_retries_per_edge < 0:
            raise BreakerError("max_retries_per_edge must be >= 0")
        if self.failure_threshold < 1 or self.cooldown_s <= 0:
            raise BreakerError("failure_threshold must be >= 1 and cooldown_s > 0")
        if self.half_open_success_threshold < 1 or self.half_open_max_probes < 1:
            raise BreakerError("half-open thresholds must be >= 1")


@dataclass
class CallContext:
    """Single directed agent-to-agent delegation call inside a trace."""

    trace_id: str
    caller: str
    callee: str
    call_chain: Tuple[str, ...] = ()
    retry_attempt: int = 0


@dataclass
class EdgeSnapshot:
    """Observable circuit state for a `(caller, callee)` delegation edge."""

    edge: Tuple[str, str]
    state: CircuitState
    consecutive_failures: int
    total_calls: int
    total_failures: int
    opened_at: Optional[float]
    half_open_successes: int
    half_open_probes: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "edge": f"{self.edge[0]}->{self.edge[1]}",
            "state": self.state.value,
            "consecutive_failures": self.consecutive_failures,
            "total_calls": self.total_calls,
            "total_failures": self.total_failures,
            "opened_at": self.opened_at,
            "half_open_successes": self.half_open_successes,
        }


@dataclass
class DispatchDecision:
    """Admission decision returned before dispatching a downstream agent call."""

    allowed: bool
    reason: RejectReason
    circuit_state: CircuitState
    retry_after_s: float = 0.0
    detail: str = "ok"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allowed": self.allowed,
            "reason": self.reason.value,
            "circuit_state": self.circuit_state.value,
            "retry_after_s": round(self.retry_after_s, 3),
            "detail": self.detail,
        }


@dataclass
class _EdgeRuntime:
    state: CircuitState = CircuitState.CLOSED
    consecutive_failures: int = 0
    total_calls: int = 0
    total_failures: int = 0
    opened_at: Optional[float] = None
    half_open_successes: int = 0
    half_open_probes: int = 0


class CascadingStormBreaker:
    """Deterministic OWASP ASI08 circuit breaker for multi-agent call graphs."""

    def __init__(self, policy: Optional[BreakerPolicy] = None) -> None:
        self.policy = policy or BreakerPolicy()
        self.policy.validate()
        self._edges: Dict[Tuple[str, str], _EdgeRuntime] = {}
        self._trace_fanout: Dict[str, int] = {}
        self._trace_edge_retries: Dict[Tuple[str, str, str], int] = {}

    def _get_edge(self, caller: str, callee: str) -> _EdgeRuntime:
        key = (caller, callee)
        if key not in self._edges:
            self._edges[key] = _EdgeRuntime()
        return self._edges[key]

    def _refresh_state(self, edge: _EdgeRuntime, ts: float) -> None:
        if edge.state == CircuitState.OPEN and edge.opened_at is not None:
            if (ts - edge.opened_at) >= self.policy.cooldown_s:
                edge.state = CircuitState.HALF_OPEN
                edge.half_open_successes = 0
                edge.half_open_probes = 0

    def before_call(self, ctx: CallContext, now: Optional[float] = None) -> DispatchDecision:
        """Evaluate hop depth, cycle detection, fan-out, retry budget, and circuit state."""
        if not ctx.trace_id.strip() or not ctx.caller.strip() or not ctx.callee.strip():
            raise BreakerError("trace_id, caller, and callee must be non-empty")
        if ctx.retry_attempt < 0:
            raise BreakerError("retry_attempt cannot be negative")

        ts = time.time() if now is None else float(now)
        edge = self._get_edge(ctx.caller, ctx.callee)
        self._refresh_state(edge, ts)

        # 1. Cycle detection
        if ctx.callee in ctx.call_chain or ctx.caller == ctx.callee:
            return DispatchDecision(
                False,
                RejectReason.CYCLE_DETECTED,
                edge.state,
                detail=f"Delegation cycle detected calling '{ctx.callee}'",
            )

        # 2. Hop depth cap
        hop_depth = len(ctx.call_chain)
        if hop_depth >= self.policy.max_hop_depth:
            return DispatchDecision(
                False,
                RejectReason.MAX_HOP_DEPTH,
                edge.state,
                detail=f"Hop depth {hop_depth} reached max_hop_depth {self.policy.max_hop_depth}",
            )

        # 3. Trace fan-out cap (only count fresh calls or retries? Count every downstream dispatch)
        used_fanout = self._trace_fanout.get(ctx.trace_id, 0)
        if used_fanout >= self.policy.max_fanout:
            return DispatchDecision(
                False,
                RejectReason.FANOUT_EXCEEDED,
                edge.state,
                detail=f"Trace '{ctx.trace_id}' exceeded max_fanout {self.policy.max_fanout}",
            )

        # 4. Per-(trace, edge) retry budget
        retry_key = (ctx.trace_id, ctx.caller, ctx.callee)
        retries_used = self._trace_edge_retries.get(retry_key, 0)
        if ctx.retry_attempt > self.policy.max_retries_per_edge or (
            ctx.retry_attempt > 0 and retries_used >= self.policy.max_retries_per_edge
        ):
            return DispatchDecision(
                False,
                RejectReason.RETRY_BUDGET_EXHAUSTED,
                edge.state,
                detail=f"Edge {ctx.caller}->{ctx.callee} exhausted retry budget ({self.policy.max_retries_per_edge})",
            )

        # 5. Circuit state check
        if edge.state == CircuitState.OPEN:
            remaining = max(0.0, self.policy.cooldown_s - (ts - (edge.opened_at or ts)))
            return DispatchDecision(
                False,
                RejectReason.CIRCUIT_OPEN,
                edge.state,
                retry_after_s=remaining,
                detail=f"Circuit OPEN for {ctx.caller}->{ctx.callee}",
            )

        if edge.state == CircuitState.HALF_OPEN:
            if edge.half_open_probes >= self.policy.half_open_max_probes:
                return DispatchDecision(
                    False,
                    RejectReason.HALF_OPEN_SATURATED,
                    edge.state,
                    retry_after_s=1.0,
                    detail="Half-open probe slots saturated",
                )
            edge.half_open_probes += 1

        # Reserve fan-out and retry counter
        self._trace_fanout[ctx.trace_id] = used_fanout + 1
        if ctx.retry_attempt > 0:
            self._trace_edge_retries[retry_key] = retries_used + 1

        backoff = 0.0
        if ctx.retry_attempt > 0:
            backoff = min(
                self.policy.max_backoff_s,
                self.policy.base_backoff_s * (2 ** (ctx.retry_attempt - 1)),
            )

        return DispatchDecision(
            True,
            RejectReason.NONE,
            edge.state,
            retry_after_s=backoff,
            detail="Call admitted",
        )

    def record_outcome(self, ctx: CallContext, success: bool, now: Optional[float] = None) -> EdgeSnapshot:
        """Update circuit breaker state after an admitted call completes."""
        ts = time.time() if now is None else float(now)
        edge = self._get_edge(ctx.caller, ctx.callee)
        self._refresh_state(edge, ts)
        edge.total_calls += 1

        if success:
            edge.consecutive_failures = 0
            if edge.state == CircuitState.HALF_OPEN:
                edge.half_open_successes += 1
                if edge.half_open_successes >= self.policy.half_open_success_threshold:
                    edge.state = CircuitState.CLOSED
                    edge.opened_at = None
                    edge.half_open_successes = 0
                    edge.half_open_probes = 0
        else:
            edge.total_failures += 1
            edge.consecutive_failures += 1
            if edge.state == CircuitState.HALF_OPEN:
                edge.state = CircuitState.OPEN
                edge.opened_at = ts
                edge.half_open_successes = 0
                edge.half_open_probes = 0
            elif edge.consecutive_failures >= self.policy.failure_threshold:
                edge.state = CircuitState.OPEN
                edge.opened_at = ts

        return self.snapshot(ctx.caller, ctx.callee)

    def snapshot(self, caller: str, callee: str) -> EdgeSnapshot:
        edge = self._get_edge(caller, callee)
        return EdgeSnapshot(
            edge=(caller, callee),
            state=edge.state,
            consecutive_failures=edge.consecutive_failures,
            total_calls=edge.total_calls,
            total_failures=edge.total_failures,
            opened_at=edge.opened_at,
            half_open_successes=edge.half_open_successes,
            half_open_probes=edge.half_open_probes,
        )
