"""阶段 6 指标和 Trace 脱敏契约测试。"""

from app.telemetry import AgentMetrics, redact_trace, stable_hash


def test_metrics_export_low_cardinality_observations():
    value = AgentMetrics()
    value.inc("agent_tool_calls", "SUCCEEDED")
    value.observe("tool_duration_ms", 12, "query_metrics")
    value.observe("tool_duration_ms", 8, "query_metrics")

    output = value.prometheus()

    assert 'relayops_agent_events_total{event="agent_tool_calls",status="SUCCEEDED"} 1' in output
    assert 'relayops_agent_tool_duration_ms_count{label="query_metrics"} 2' in output
    assert 'relayops_agent_tool_duration_ms_sum{label="query_metrics"} 20.000' in output


def test_trace_hash_is_stable_and_redaction_does_not_keep_sensitive_text():
    payload = {"incident": "same", "values": [1, 2]}
    assert stable_hash(payload) == stable_hash({"values": [1, 2], "incident": "same"})

    safe = redact_trace({"token": "secret", "content": "long production log", "nested": {"value": "ok"}})
    assert safe["token"] == "[REDACTED]"
    assert safe["content"] == "[REDACTED]"
    assert safe["nested"]["value"] == "ok"
