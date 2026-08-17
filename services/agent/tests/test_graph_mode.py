from app.stage_runner import resolve_graph_mode


def test_graph_mode_prefers_new_two_state_configuration() -> None:
    assert resolve_graph_mode({"AGENT_GRAPH_MODE": "langgraph", "AGENT_DYNAMIC_GRAPH_MODE": "off"}) == "langgraph"
    assert resolve_graph_mode({"AGENT_GRAPH_MODE": "legacy", "AGENT_DYNAMIC_GRAPH_MODE": "shadow"}) == "legacy"


def test_graph_mode_keeps_old_configuration_read_compatible() -> None:
    assert resolve_graph_mode({"AGENT_DYNAMIC_GRAPH_MODE": "off"}) == "legacy"
    assert resolve_graph_mode({"AGENT_DYNAMIC_GRAPH_MODE": "shadow"}) == "legacy"
    assert resolve_graph_mode({"AGENT_DYNAMIC_GRAPH_MODE": "primary"}) == "langgraph"
