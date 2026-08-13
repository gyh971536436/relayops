"""Agent Context 的预算计算和可替换 Token 估算器。"""

from __future__ import annotations

import json
import math
from typing import Any

from .models import ContextBudget, RunLimits


def estimate_tokens(value: Any) -> int:
    """离线确定性估算：UTF-8 JSON 字符数按每四字符一个 Token 估算。"""
    if not isinstance(value, str):
        value = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return max(1, math.ceil(len(value) / 4))


def estimate_chars(value: Any) -> int:
    """返回规范化 JSON 的字符数，便于报告中解释大小变化。"""
    if isinstance(value, str):
        return len(value)
    return len(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str))


def context_budget(limits: RunLimits, *, skill_token_budget: int, skill_max_tool_calls: int) -> ContextBudget:
    """将请求级和 Skill 级约束收敛成 Context Builder 使用的最小预算。"""
    return ContextBudget(
        max_context_tokens=min(limits.max_context_tokens, skill_token_budget),
        reserved_output_tokens=limits.reserved_output_tokens,
        max_evidence_items=limits.max_evidence_items,
        max_tool_calls=min(limits.max_tool_calls, skill_max_tool_calls),
        max_log_chars=limits.max_log_chars,
    )
