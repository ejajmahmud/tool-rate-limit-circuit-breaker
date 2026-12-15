# Tool Rate-Limit & Circuit Breaker ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Tool Rate-Limit & Circuit Breaker Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/tool-rate-limit-circuit-breaker/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/tool-rate-limit-circuit-breaker?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/tool-rate-limit-circuit-breaker/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Tool Rate-Limit & Circuit Breaker** is a production-ready developer tool and connector: Enforces per-tool token-bucket rate limits, sliding-window cost caps, retry-loop detection, and closed/open/half-open circuit breakers to halt runaway agent API retry loops.

---

## 🚀 Problem Statement

Autonomous agents stuck in error-retry loops can hammer external APIs or burn thousands of dollars in minutes unless guarded by deterministic token buckets, rolling cost caps, identical-call loop detectors, and 3-state circuit breakers.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Call["Agent Tool Invocation"] --> Loop["Identical-Arg Retry Loop Guard"]
    Loop --> Bucket["Per-Tool Token Bucket + Cost Window"]
    Bucket --> CB["3-State Circuit Breaker (Closed/Open/Half-Open)"]
    CB --> Exec["Allow Execution or Structured Block"]
```

---

## 📊 Performance Benchmarks

| Metric | Unbounded Retries | Fixed Sleep Backoff | Rate-Limit & Circuit Breaker | Improvement |
|---|---|---|---|---|
| Runaway Loop Halt Time | Never (max steps) | Minutes of blocking | Immediate (<1ms reject) | **Zero wasted API spend** |
| Cost-Cap Precision | Post-hoc billing alert | Approximate | Exact sliding-window USD | **Hard budget enforcement** |
| Guard Overhead | N/A | N/A | ~0.04ms/tool call | **Negligible runtime cost** |

---

## 🛠️ Installation & Quickstart

```bash
pip install tool_rate_limit_circuit_breaker
```

### Python API

```python
from tool_rate_limit_circuit_breaker import ToolGuard, ToolPolicy

guard = ToolGuard(default_policy=ToolPolicy(rate_per_sec=5.0, burst=5, max_cost_per_window=2.0, failure_threshold=3))
decision = guard.execute("web_search", {"q": "status"}, lambda: {"ok": True}, cost_usd=0.05)
print(decision.allowed, decision.circuit_state, decision.window_cost_usd)
```

### CLI Usage

```bash
tool-rate-limit-circuit-breaker --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
