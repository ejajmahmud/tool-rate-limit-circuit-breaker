"""Unit tests for tool_rate_limit_circuit_breaker."""
import io
import json
import unittest
from contextlib import redirect_stdout

from tool_rate_limit_circuit_breaker import (
    CircuitState,
    GuardBlockedError,
    GuardConfigError,
    ToolGuard,
    ToolPolicy,
)
from tool_rate_limit_circuit_breaker.cli import main


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


class TestToolRateLimitCircuitBreaker(unittest.TestCase):
    def test_token_bucket_and_refill(self) -> None:
        clk = FakeClock(10.0)
        pol = ToolPolicy(rate_per_sec=2.0, burst=2.0, loop_repeat_threshold=10)
        guard = ToolGuard(default_policy=pol, clock=clk)

        self.assertTrue(guard.execute("api", {"i": 1}, lambda: 1).allowed)
        self.assertTrue(guard.execute("api", {"i": 2}, lambda: 2).allowed)
        blocked = guard.execute("api", {"i": 3}, lambda: 3)
        self.assertFalse(blocked.allowed)
        self.assertEqual(blocked.code, "RATE_LIMITED")
        self.assertGreater(blocked.retry_after_seconds, 0.0)

        clk.advance(1.0)
        self.assertTrue(guard.execute("api", {"i": 4}, lambda: 4).allowed)

    def test_circuit_breaker_open_half_open_closed_lifecycle(self) -> None:
        clk = FakeClock(0.0)
        pol = ToolPolicy(
            failure_threshold=2,
            recovery_timeout_seconds=10.0,
            half_open_success_threshold=2,
            loop_repeat_threshold=10,
        )
        guard = ToolGuard(default_policy=pol, clock=clk)

        def boom() -> None:
            raise RuntimeError("502")

        r1 = guard.execute("svc", {"a": 1}, boom)
        self.assertEqual(r1.code, "TOOL_EXECUTION_ERROR")
        self.assertEqual(r1.circuit_state, CircuitState.CLOSED.value)

        r2 = guard.execute("svc", {"a": 2}, boom)
        self.assertEqual(r2.circuit_state, CircuitState.OPEN.value)

        with self.assertRaises(GuardBlockedError) as ctx:
            guard.execute("svc", {"a": 3}, lambda: "ok", raise_on_block=True)
        self.assertEqual(ctx.exception.code, "CIRCUIT_OPEN")

        clk.advance(10.0)
        p1 = guard.execute("svc", {"a": 4}, lambda: "ok")
        self.assertTrue(p1.allowed)
        self.assertEqual(p1.circuit_state, CircuitState.HALF_OPEN.value)

        p2 = guard.execute("svc", {"a": 5}, lambda: "ok")
        self.assertTrue(p2.allowed)
        self.assertEqual(p2.circuit_state, CircuitState.CLOSED.value)

    def test_sliding_window_cost_cap_and_retry_loop_detector(self) -> None:
        clk = FakeClock(0.0)
        pol = ToolPolicy(
            rate_per_sec=100.0,
            burst=100.0,
            window_seconds=60.0,
            max_cost_per_window=1.0,
            loop_repeat_threshold=3,
            loop_window_seconds=10.0,
        )
        guard = ToolGuard(default_policy=pol, clock=clk)

        self.assertTrue(guard.execute("llm", {"x": 1}, lambda: "a", cost_usd=0.6).allowed)
        over_cost = guard.execute("llm", {"x": 2}, lambda: "b", cost_usd=0.5)
        self.assertFalse(over_cost.allowed)
        self.assertEqual(over_cost.code, "COST_CAP_EXCEEDED")

        # Loop guard blocks 3rd identical call within 10s
        self.assertTrue(guard.execute("tool", {"same": True}, lambda: 1, cost_usd=0.0).allowed)
        self.assertTrue(guard.execute("tool", {"same": True}, lambda: 2, cost_usd=0.0).allowed)
        loop_blk = guard.execute("tool", {"same": True}, lambda: 3, cost_usd=0.0)
        self.assertFalse(loop_blk.allowed)
        self.assertEqual(loop_blk.code, "RETRY_LOOP_DETECTED")

    def test_config_errors(self) -> None:
        with self.assertRaises(GuardConfigError):
            ToolPolicy(rate_per_sec=0)
        with self.assertRaises(GuardConfigError):
            ToolPolicy(loop_repeat_threshold=1)

    def test_cli_demo(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        codes = [step["code"] for step in data["trace"]]
        self.assertIn("RETRY_LOOP_DETECTED", codes)
        self.assertIn("CIRCUIT_OPEN", codes)


if __name__ == "__main__":
    unittest.main()
