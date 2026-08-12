"""本地 Prometheus Endpoint 使用的低基数 Agent 指标。"""

from __future__ import annotations

from collections import Counter
from threading import Lock


class AgentMetrics:
    def __init__(self) -> None:
        self._lock = Lock(); self.counters: Counter[tuple[str, str]] = Counter()

    def inc(self, metric: str, label: str = "all") -> None:
        with self._lock: self.counters[(metric, label)] += 1

    def prometheus(self) -> str:
        with self._lock:
            lines = ["# TYPE relayops_agent_events_total counter"]
            lines.extend(f'relayops_agent_events_total{{event="{metric}",status="{label}"}} {value}' for (metric,label),value in sorted(self.counters.items()))
            return "\n".join(lines) + "\n"


metrics = AgentMetrics()
