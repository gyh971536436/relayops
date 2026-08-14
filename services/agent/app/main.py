"""Agent Runtime 的 FastAPI 入口，以及可选的持久化 Worker 启动逻辑。"""

from __future__ import annotations

import os
import asyncio
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, status

from .graph import InvestigationGraph
from .core_client import CoreClient
from .models import RunView, StartRunRequest, StartVerificationRequest
from .repository import MemoryRunRepository
from .reasoner import DeterministicReasoner, OpenAIReasoner
from .runtime import AgentRuntime
from .tools import FixtureObservabilitySource, HTTPObservabilitySource, RunbookSearch, ToolRegistry
from .mcp_transport import MCPObservabilityAdapter, StreamableHTTPMCPClient, build_mcp_tools
from .verification import RecoveryVerifier
from .stage_runner import DurableStageRunner
from .worker import AgentWorker
from .telemetry import metrics
from .dynamic_graph import DynamicInvestigationGraph
from .langgraph_checkpoint import SQLiteCheckpointSaver
from fastapi.responses import PlainTextResponse


def create_app(*, runtime: AgentRuntime | None = None, worker: AgentWorker | None = None) -> FastAPI:
    mode = os.getenv("AGENT_OBSERVABILITY_MODE", "fixture")
    source = HTTPObservabilitySource(os.getenv("DEMO_ORDER_BASE_URL", "http://localhost:8090")) if mode == "http" else FixtureObservabilitySource()
    reasoner = OpenAIReasoner(os.getenv("OPENAI_MODEL", "")) if os.getenv("AGENT_REASONER_MODE") == "openai" else DeterministicReasoner()
    registry = ToolRegistry(source, RunbookSearch())
    transport = os.getenv("AGENT_TOOL_TRANSPORT", "internal").lower()
    if transport == "mcp":
        allowed_servers = {item.strip() for item in os.getenv("MCP_ALLOWED_SERVERS", "observability").split(",") if item.strip()}
        mcp_client = StreamableHTTPMCPClient(
            os.getenv("MCP_OBSERVABILITY_URL", "http://localhost:8100/mcp"),
            os.getenv("MCP_INTERNAL_TOKEN", ""),
        )
        tools = build_mcp_tools(MCPObservabilityAdapter(mcp_client, allowed_servers=allowed_servers), registry)
    elif transport == "internal":
        tools = registry
    else:
        raise ValueError("AGENT_TOOL_TRANSPORT must be internal or mcp")
    graph = InvestigationGraph(tools, reasoner)
    if runtime is None:
        runtime = AgentRuntime(graph, MemoryRunRepository())
    verifier = RecoveryVerifier(source)
    if worker is None and os.getenv("AGENT_WORKER_ENABLED", "false").lower() == "true":
        core = CoreClient(
            os.getenv("CORE_INTERNAL_BASE_URL", "http://localhost:8080"),
            os.getenv("AGENT_INTERNAL_TOKEN", "local-agent-callback-secret"),
        )
        graph.tools.audit_sink = core.record_tool_invocation
        if isinstance(reasoner, OpenAIReasoner):
            reasoner.audit_sink = core.record_model_call
        dynamic_mode = os.getenv("AGENT_DYNAMIC_GRAPH_MODE", "off").lower()
        dynamic = None
        if dynamic_mode == "shadow":
            saver = SQLiteCheckpointSaver(os.getenv("LANGGRAPH_CHECKPOINT_DB", "/tmp/relayops-langgraph.sqlite3"))
            dynamic = DynamicInvestigationGraph(
                graph,
                saver,
                max_rounds=max(1, int(os.getenv("AGENT_MAX_INVESTIGATION_ROUNDS", "3"))),
            )
        worker = AgentWorker(core, DurableStageRunner(graph, verifier, core, dynamic))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        worker_task: asyncio.Task[None] | None = None
        if worker is not None:
            worker_task = asyncio.create_task(worker.run_forever(), name="relayops-agent-worker")
        try:
            yield
        finally:
            if worker_task is not None:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)
            if worker is not None:
                await worker.close()
            close_source = getattr(source, "close", None)
            if close_source is not None:
                await close_source()

    app = FastAPI(title="RelayOps Agent Runtime", version="0.2.0", lifespan=lifespan)
    app.state.runtime = runtime
    app.state.verifier = verifier
    app.state.worker = worker

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def prometheus_metrics() -> str:
        return metrics.prometheus()

    @app.post("/api/v1/runs", response_model=RunView, status_code=status.HTTP_202_ACCEPTED)
    async def start_run(request: StartRunRequest, wait: bool = Query(default=False)) -> RunView:
        if wait:
            return await app.state.runtime.execute_and_wait(request)
        return await app.state.runtime.start(request)

    @app.get("/api/v1/runs/{run_id}", response_model=RunView)
    async def get_run(run_id: UUID) -> RunView:
        run = await app.state.runtime.get(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="run not found")
        return run

    @app.post("/api/v1/verifications", status_code=status.HTTP_202_ACCEPTED)
    async def start_verification(request: StartVerificationRequest, background: BackgroundTasks) -> dict[str, str]:
        background.add_task(app.state.verifier.verify, request)
        return {"status": "accepted", "tool_call_id": str(request.tool_call_id)}

    return app


app = create_app()
