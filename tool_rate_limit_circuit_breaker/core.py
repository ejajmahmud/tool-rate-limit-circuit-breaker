"""Core per-tool token bucket, sliding-window cost limiter, retry-loop detector, and 3-state circuit breaker."""
import hashlib
import json
import time
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Deque, Dict, Optional, Tuple


class CircuitState(str, Enum):
    """Three-state circuit breaker lifecycle."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class GuardConfigError(Exception):
    """Raised when rate-limit or circuit-breaker configuration parameters are invalid."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class GuardBlockedError(Exception):
    """Raised when a tool call is blocked by rate limit, cost cap, loop guard, or open circuit."""

    def __init__(self, code: str, tool_name: str, message: str, retry_after: float = 0.0) -> None:
        super().__init__(message)
        self.code = code
        self.tool_name = tool_name
        self.message = message
        self.retry_after = retry_after


@dataclass(frozen=True)
class ToolPolicy:
    """Per-tool reliability, rate-limiting, cost-cap, and circuit-breaker policy."""

    rate_per_sec: float = 10.0
    burst: float = 10.0
    window_seconds: float = 60.0
    max_calls_per_window: int = 100
    max_cost_per_window: float = 5.0
    failure_threshold: int = 3
    recovery_timeout_seconds: float = 30.0
    half_open_success_threshold: int = 2
    loop_repeat_threshold: int = 4
    loop_window_seconds: float = 15.0

    def __post_init__(self) -> None:
        if self.rate_per_sec <= 0 or self.burst <= 0:
            raise GuardConfigError("INVALID_BUCKET", "rate_per_sec and burst must be > 0.")
        if self.window_seconds <= 0 or self.max_calls_per_window <= 0 or self.max_cost_per_window < 0:
            raise GuardConfigError("INVALID_WINDOW", "Sliding window limits must be positive.")
        if self.failure_threshold <= 0 or self.recovery_timeout_seconds <= 0 or self.half_open_success_threshold <= 0:
            raise GuardConfigError("INVALID_BREAKER", "Circuit breaker thresholds and timeouts must be > 0.")
        if self.loop_repeat_threshold <= 1 or self.loop_window_seconds <= 0:
            raise GuardConfigError("INVALID_LOOP_GUARD", "loop_repeat_threshold must be > 1 and window > 0.")


@dataclass(frozen=True)
class GuardDecision:
    """Structured outcome of a guarded tool execution attempt."""

    allowed: bool
    tool_name: str
    code: str
    circuit_state: str
    remaining_tokens: float
    window_calls: int
    window_cost_usd: float
    retry_after_seconds: float
    result: Any = None
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allowed": self.allowed,
            "tool_name": self.tool_name,
            "code": self.code,
            "circuit_state": self.circuit_state,
            "remaining_tokens": round(self.remaining_tokens, 3),
            "window_calls": self.window_calls,
            "window_cost_usd": round(self.window_cost_usd, 4),
            "retry_after_seconds": round(self.retry_after_seconds, 3),
            "error": self.error,
        }


class TokenBucket:
    """Deterministic continuous-refill token bucket."""

    def __init__(self, rate_per_sec: float, capacity: float, clock: Callable[[], float]) -> None:
        self.rate_per_sec = float(rate_per_sec)
        self.capacity = float(capacity)
        self._clock = clock
        self._tokens = float(capacity)
        self._last_ts = clock()

    def _refill(self) -> None:
        now = self._clock()
        elapsed = max(0.0, now - self._last_ts)
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate_per_sec)
        self._last_ts = now

    @property
    def tokens(self) -> float:
        self._refill()
        return self._tokens

    def try_acquire(self, amount: float = 1.0) -> Tuple[bool, float]:
        self._refill()
        if self._tokens >= amount:
            self._tokens -= amount
            return True, 0.0
        deficit = amount - self._tokens
        return False, deficit / self.rate_per_sec


class SlidingWindowLimiter:
    """Rolling time-window tracker for call count and cumulative USD cost."""

    def __init__(self, window_seconds: float, max_calls: int, max_cost_usd: float, clock: Callable[[], float]) -> None:
        self.window_seconds = window_seconds
        self.max_calls = max_calls
        self.max_cost_usd = max_cost_usd
        self._clock = clock
        self._events: Deque[Tuple[float, float]] = deque()
        self._running_cost = 0.0

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._events and self._events[0][0] <= cutoff:
            _, cost = self._events.popleft()
            self._running_cost = max(0.0, self._running_cost - cost)

    def snapshot(self) -> Tuple[int, float]:
        self._prune(self._clock())
        return len(self._events), self._running_cost

    def check_and_record(self, cost_usd: float) -> Tuple[bool, str, float]:
        if cost_usd < 0:
            raise GuardConfigError("INVALID_COST", "cost_usd cannot be negative.")
        now = self._clock()
        self._prune(now)
        if len(self._events) + 1 > self.max_calls:
            retry_after = max(0.0, (self._events[0][0] + self.window_seconds) - now) if self._events else self.window_seconds
            return False, "WINDOW_CALL_CAP_EXCEEDED", retry_after
        if self._running_cost + cost_usd > self.max_cost_usd + 1e-12:
            retry_after = max(0.0, (self._events[0][0] + self.window_seconds) - now) if self._events else self.window_seconds
            return False, "COST_CAP_EXCEEDED", retry_after
        self._events.append((now, cost_usd))
        self._running_cost += cost_usd
        return True, "ALLOWED", 0.0


class CircuitBreaker:
    """Closed / Open / Half-Open circuit breaker."""

    def __init__(
        self,
        failure_threshold: int,
        recovery_timeout_seconds: float,
        half_open_success_threshold: int,
        clock: Callable[[], float],
    ) -> None:
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.half_open_success_threshold = half_open_success_threshold
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._half_open_successes = 0
        self._opened_at = 0.0

    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN:
            if (self._clock() - self._opened_at) >= self.recovery_timeout_seconds:
                self._state = CircuitState.HALF_OPEN
                self._half_open_successes = 0
        return self._state

    def allow_request(self) -> Tuple[bool, float]:
        st = self.state
        if st == CircuitState.OPEN:
            remaining = max(0.0, self.recovery_timeout_seconds - (self._clock() - self._opened_at))
            return False, remaining
        return True, 0.0

    def record_success(self) -> None:
        st = self.state
        if st == CircuitState.HALF_OPEN:
            self._half_open_successes += 1
            if self._half_open_successes >= self.half_open_success_threshold:
                self._state = CircuitState.CLOSED
                self._consecutive_failures = 0
                self._half_open_successes = 0
        else:
            self._consecutive_failures = 0

    def record_failure(self) -> None:
        st = self.state
        if st == CircuitState.HALF_OPEN:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()
            self._half_open_successes = 0
            return
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()


class _ToolState:
    def __init__(self, policy: ToolPolicy, clock: Callable[[], float]) -> None:
        self.policy = policy
        self.clock = clock
        self.bucket = TokenBucket(policy.rate_per_sec, policy.burst, clock)
        self.window = SlidingWindowLimiter(policy.window_seconds, policy.max_calls_per_window, policy.max_cost_per_window, clock)
        self.breaker = CircuitBreaker(
            policy.failure_threshold,
            policy.recovery_timeout_seconds,
            policy.half_open_success_threshold,
            clock,
        )
        self.recent_signatures: Deque[Tuple[float, str]] = deque()

    def check_loop(self, args_obj: Any) -> bool:
        now = self.clock()
        cutoff = now - self.policy.loop_window_seconds
        while self.recent_signatures and self.recent_signatures[0][0] <= cutoff:
            self.recent_signatures.popleft()
        canonical = json.dumps(args_obj, sort_keys=True, default=str)
        sig = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        same_count = sum(1 for _, prev in self.recent_signatures if prev == sig)
        if same_count + 1 >= self.policy.loop_repeat_threshold:
            return False
        self.recent_signatures.append((now, sig))
        return True


class ToolGuard:
    """Orchestrates per-tool rate limits, cost caps, loop detection, and circuit breaking."""

    def __init__(
        self,
        default_policy: Optional[ToolPolicy] = None,
        per_tool_policies: Optional[Dict[str, ToolPolicy]] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self.default_policy = default_policy if default_policy is not None else ToolPolicy()
        self.per_tool_policies = dict(per_tool_policies or {})
        self.clock = clock if clock is not None else time.monotonic
        self._states: Dict[str, _ToolState] = {}

    def _get_state(self, tool_name: str) -> _ToolState:
        if not tool_name or not str(tool_name).strip():
            raise GuardConfigError("INVALID_TOOL_NAME", "tool_name must be non-empty.")
        if tool_name not in self._states:
            pol = self.per_tool_policies.get(tool_name, self.default_policy)
            self._states[tool_name] = _ToolState(pol, self.clock)
        return self._states[tool_name]

    def execute(
        self,
        tool_name: str,
        args: Any,
        fn: Callable[[], Any],
        cost_usd: float = 0.0,
        raise_on_block: bool = False,
    ) -> GuardDecision:
        """Evaluate guardrails and invoke fn() if allowed, updating circuit breaker state."""
        st = self._get_state(tool_name)

        allowed_cb, cb_retry = st.breaker.allow_request()
        w_calls, w_cost = st.window.snapshot()
        if not allowed_cb:
            if raise_on_block:
                raise GuardBlockedError("CIRCUIT_OPEN", tool_name, "Circuit breaker is open.", cb_retry)
            return GuardDecision(False, tool_name, "CIRCUIT_OPEN", st.breaker.state.value, st.bucket.tokens, w_calls, w_cost, cb_retry, error="Circuit breaker open")

        if not st.check_loop(args):
            if raise_on_block:
                raise GuardBlockedError("RETRY_LOOP_DETECTED", tool_name, "Identical tool invocation loop halted.", st.policy.loop_window_seconds)
            return GuardDecision(False, tool_name, "RETRY_LOOP_DETECTED", st.breaker.state.value, st.bucket.tokens, w_calls, w_cost, st.policy.loop_window_seconds, error="Retry loop detected")

        ok_tok, tok_retry = st.bucket.try_acquire(1.0)
        if not ok_tok:
            if raise_on_block:
                raise GuardBlockedError("RATE_LIMITED", tool_name, "Token bucket exhausted.", tok_retry)
            return GuardDecision(False, tool_name, "RATE_LIMITED", st.breaker.state.value, st.bucket.tokens, w_calls, w_cost, tok_retry, error="Rate limit exceeded")

        ok_win, win_code, win_retry = st.window.check_and_record(cost_usd)
        w_calls, w_cost = st.window.snapshot()
        if not ok_win:
            if raise_on_block:
                raise GuardBlockedError(win_code, tool_name, f"Sliding window limit reached: {win_code}.", win_retry)
            return GuardDecision(False, tool_name, win_code, st.breaker.state.value, st.bucket.tokens, w_calls, w_cost, win_retry, error=win_code)

        try:
            output = fn()
        except Exception as exc:
            st.breaker.record_failure()
            return GuardDecision(
                False,
                tool_name,
                "TOOL_EXECUTION_ERROR",
                st.breaker.state.value,
                st.bucket.tokens,
                w_calls,
                w_cost,
                0.0,
                error=str(exc),
            )

        st.breaker.record_success()
        return GuardDecision(
            True,
            tool_name,
            "ALLOWED",
            st.breaker.state.value,
            st.bucket.tokens,
            w_calls,
            w_cost,
            0.0,
            result=output,
        )
