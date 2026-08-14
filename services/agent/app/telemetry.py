"""Agent 的低基数指标和脱敏 Trace 辅助工具。

这里不保存完整 Prompt、工具参数或生产日志；Trace 只使用稳定哈希和有限长度
元数据。指标 label 只能使用阶段、状态和错误分类等有限集合，不能放 incident_id。
"""

from __future__ import annotations

from collections import Counter
import hashlib
import json
from threading import Lock
from typing import Any


class AgentMetrics:
    def __init__(self) -> None:
        """初始化进程内计数器和摘要统计，供 Prometheus 导出。"""
        self._lock = Lock()
        self.counters: Counter[tuple[str, str]] = Counter()
        self.observations: dict[tuple[str, str], dict[str, float]] = {}

    def inc(self, metric: str, label: str = "all") -> None:
        """累加低基数计数，label 只能是阶段/状态等有限集合。"""
        with self._lock: self.counters[(metric, label)] += 1

    def observe(self, metric: str, value: float, label: str = "all") -> None:
        """记录低基数的 count/sum/max，避免在进程内保存每次请求明细。"""
        with self._lock:
            item = self.observations.setdefault((metric, label), {"count": 0.0, "sum": 0.0, "max": 0.0})
            item["count"] += 1
            item["sum"] += max(0.0, value)
            item["max"] = max(item["max"], value)

    def prometheus(self) -> str:
        """把计数器和摘要格式化为 Prometheus 文本，供 /metrics 暴露。"""
        with self._lock:
            lines = ["# TYPE relayops_agent_events_total counter"]
            lines.extend(f'relayops_agent_events_total{{event="{metric}",status="{label}"}} {value}' for (metric,label),value in sorted(self.counters.items()))
            for (metric, label), item in sorted(self.observations.items()):
                lines.append(f'# TYPE relayops_agent_{metric} summary')
                lines.append(f'relayops_agent_{metric}_count{{label="{label}"}} {int(item["count"])}')
                lines.append(f'relayops_agent_{metric}_sum{{label="{label}"}} {item["sum"]:.3f}')
                lines.append(f'relayops_agent_{metric}_max{{label="{label}"}} {item["max"]:.3f}')
            return "\n".join(lines) + "\n"


def stable_hash(value: Any) -> str:
    """对结构化输入做稳定 SHA-256；Trace 保存哈希而不是原文。"""
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(encoded).hexdigest()


def redact_trace(value: Any, *, max_chars: int = 200) -> Any:
    """递归移除敏感字段并限制 Trace 字符串长度。"""
    secret = ("token", "secret", "password", "authorization", "api_key", "prompt", "content")
    if isinstance(value, dict):
        result: dict[str, Any] = {}
        for key, child in value.items():
            if any(part in str(key).lower() for part in secret):
                result[str(key)] = "[REDACTED]"
            else:
                result[str(key)] = redact_trace(child, max_chars=max_chars)
        return result
    if isinstance(value, list):
        return [redact_trace(item, max_chars=max_chars) for item in value[:32]]
    if isinstance(value, str):
        return value if len(value) <= max_chars else value[:max_chars] + "...[TRUNCATED]"
    return value


metrics = AgentMetrics()
