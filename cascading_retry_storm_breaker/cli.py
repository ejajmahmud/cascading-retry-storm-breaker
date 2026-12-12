"""CLI for Cascading Retry Storm Breaker."""
import argparse
import json
import sys
from typing import List, Optional
from .core import BreakerError, BreakerPolicy, CallContext, CascadingStormBreaker


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="OWASP ASI08 multi-agent cascading-failure circuit breaker")
    parser.add_argument("--max-hops", type=int, default=3)
    parser.add_argument("--max-fanout", type=int, default=8)
    parser.add_argument("--failure-threshold", type=int, default=2)
    parser.add_argument("--cooldown", type=float, default=20.0)
    args = parser.parse_args(argv)

    try:
        breaker = CascadingStormBreaker(
            BreakerPolicy(
                max_hop_depth=args.max_hops,
                max_fanout=args.max_fanout,
                failure_threshold=args.failure_threshold,
                cooldown_s=args.cooldown,
            )
        )
    except BreakerError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1

    events = []
    for idx in range(3):
        ctx = CallContext("trace-demo", "planner", "worker", ("planner",), retry_attempt=0)
        dec = breaker.before_call(ctx, now=100.0 + idx)
        events.append({"step": f"call_{idx}", "decision": dec.to_dict()})
        if dec.allowed:
            breaker.record_outcome(ctx, success=False, now=100.5 + idx)

    probe_ctx = CallContext("trace-demo", "planner", "worker", ("planner",))
    half_open_dec = breaker.before_call(probe_ctx, now=125.0)
    events.append({"step": "half_open_probe", "decision": half_open_dec.to_dict()})

    print(json.dumps({"events": events, "edge": breaker.snapshot("planner", "worker").to_dict()}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
