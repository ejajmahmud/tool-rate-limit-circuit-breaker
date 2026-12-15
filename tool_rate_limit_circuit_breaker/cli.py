"""CLI entrypoint for tool-rate-limit-circuit-breaker."""
import argparse
import json
import sys
from typing import List, Optional

from .core import GuardConfigError, ToolGuard, ToolPolicy


class _SimClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tool-rate-limit-circuit-breaker",
        description="Simulate per-tool token-bucket rate limits, sliding cost caps, loop detection, and circuit breakers.",
    )
    parser.add_argument("--rate", type=float, default=5.0, help="Token refill rate per second")
    parser.add_argument("--burst", type=float, default=3.0, help="Token bucket burst capacity")
    parser.add_argument("--cost-cap", type=float, default=1.0, help="Max USD spend per 60s window")
    parser.add_argument("--failure-threshold", type=int, default=2, help="Consecutive failures to trip circuit")
    parser.add_argument("--demo", action="store_true", help="Run built-in runaway loop & circuit-breaker demo")
    args = parser.parse_args(argv)

    try:
        clock = _SimClock()
        policy = ToolPolicy(
            rate_per_sec=args.rate,
            burst=args.burst,
            max_cost_per_window=args.cost_cap,
            failure_threshold=args.failure_threshold,
            loop_repeat_threshold=3,
        )
        guard = ToolGuard(default_policy=policy, clock=clock)

        trace = []
        # 1. Healthy call
        trace.append(guard.execute("search_web", {"q": "ai"}, lambda: "ok", cost_usd=0.25).to_dict())
        # 2. Trigger identical-arg retry loop
        trace.append(guard.execute("search_web", {"q": "stuck"}, lambda: "1", cost_usd=0.10).to_dict())
        trace.append(guard.execute("search_web", {"q": "stuck"}, lambda: "2", cost_usd=0.10).to_dict())
        trace.append(guard.execute("search_web", {"q": "stuck"}, lambda: "3", cost_usd=0.10).to_dict())

        # 3. Trigger circuit breaker open on another tool
        def _fail() -> None:
            raise RuntimeError("upstream 503")

        for idx in range(args.failure_threshold + 1):
            trace.append(guard.execute("db_query", {"id": idx}, _fail, cost_usd=0.05).to_dict())

        print(json.dumps({"trace": trace}, indent=2))
        return 0
    except GuardConfigError as exc:
        print(json.dumps({"status": "error", "code": exc.code, "message": exc.message}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
