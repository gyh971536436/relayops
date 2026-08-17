"""Agent Runtime 的 FastAPI 入口，以及可选的持久化 Worker 启动逻辑。"""

from __future__ import annotations

import os
import asyncio
import secrets
from contextlib import asynccontextmanager
from urllib.parse import urlparse
from uuid import UUID

from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Query, status

from .graph import InvestigationGraph
from .core_client import CoreClient
from .models import RunView, StartRunRequest, StartVerificationRequest
from .repository import MemoryRunRepository
from .reasoner import DeterministicReasoner, OpenAIReasoner
from .runtime import AgentRuntime
from .tools import FixtureObservabilitySource, HTTPObservabilitySource, RunbookSearch, ToolRegistry
from .knowledge import PostgresKnowledgeRepository
from .mcp_transport import MCPObservabilityAdapter, StreamableHTTPMCPClient, build_mcp_tools
from .verification import RecoveryVerifier
from .stage_runner import DurableStageRunner, resolve_graph_mode
from .worker import AgentWorker
from .telemetry import metrics
from .dynamic_graph import DynamicInvestigationGraph
from .langgraph_checkpoint import PostgresCheckpointSaver, SQLiteCheckpointSaver
from fastapi.responses import PlainTextResponse


def create_app(*, runtime: AgentRuntime | None = None, worker: AgentWorker | None = None) -> FastAPI:
    """组装调查图、演示 Runtime 与可选持久化 Worker，并注册内部 API。"""
    mode = os.getenv("AGENT_OBSERVABILITY_MODE", "fixture")
    source = HTTPObservabilitySource(os.getenv("DEMO_ORDER_BASE_URL", "http://localhost:8090")) if mode == "http" else FixtureObservabilitySource()
    reasoner = OpenAIReasoner(os.getenv("OPENAI_MODEL", "")) if os.getenv("AGENT_REASONER_MODE") == "openai" else DeterministicReasoner()
    knowledge_repository = None
    knowledge_dsn = os.getenv("KNOWLEDGE_DATABASE_URL") or os.getenv("DATABASE_URL")
    if os.getenv("KNOWLEDGE_RAG_ENABLED", "false").lower() in {"1", "true", "yes"} and knowledge_dsn:
        knowledge_repository = PostgresKnowledgeRepository(
            knowledge_dsn,
            min_size=max(1, int(os.getenv("KNOWLEDGE_DB_MIN_CONNS", "1"))),
            max_size=max(1, int(os.getenv("KNOWLEDGE_DB_MAX_CONNS", "4"))),
        )
    registry = ToolRegistry(source, RunbookSearch(repository=knowledge_repository))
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
        graph_mode = resolve_graph_mode()
        dynamic = None
        if graph_mode == "langgraph":
            backend = os.getenv("LANGGRAPH_CHECKPOINT_BACKEND", "postgres").lower()
            if backend == "postgres":
                saver = PostgresCheckpointSaver.from_env()
            elif backend == "sqlite":
                saver = SQLiteCheckpointSaver(os.getenv("LANGGRAPH_CHECKPOINT_DB", "/tmp/relayops-langgraph.sqlite3"))
            else:
                raise ValueError("LANGGRAPH_CHECKPOINT_BACKEND must be postgres or sqlite")
            dynamic = DynamicInvestigationGraph(
                graph,
                saver,
                max_rounds=max(1, int(os.getenv("AGENT_MAX_INVESTIGATION_ROUNDS", "3"))),
            )
        worker = AgentWorker(core, DurableStageRunner(graph, verifier, core, dynamic))
    expected_internal_token = os.getenv("AGENT_INTERNAL_TOKEN", "local-agent-callback-secret")
    callback_base = os.getenv("CORE_INTERNAL_BASE_URL", "http://localhost:8080")

    def require_internal_token(x_relayops_internal_token: str | None = Header(default=None)) -> None:
        """校验内部 Token，阻止未授权调用方启动调查或读取 Run。"""
        if not x_relayops_internal_token or not secrets.compare_digest(x_relayops_internal_token, expected_internal_token):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid internal token")

    def validate_callback(url: str | None) -> None:
        """限制回调只能指向配置的 Core 内部 API，防止步骤事件被劫持。"""
        if not url:
            return
        target, allowed = urlparse(url), urlparse(callback_base)
        try:
            same_origin = (target.scheme, target.hostname, target.port) == (allowed.scheme, allowed.hostname, allowed.port)
        except ValueError:
            same_origin = False
        if target.scheme not in {"http", "https"} or not same_origin or not target.path.startswith("/internal/v1/"):
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail="callback_url must target the configured Core internal API")

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        """启动时拉起持久化 Worker，关闭时取消任务并释放 HTTP 客户端。"""
        worker_task: asyncio.Task[None] | None = None
        if worker is not None:
            prepare = getattr(worker.runner, "prepare", None)
            if prepare is not None:
                await prepare()
            worker_task = asyncio.create_task(worker.run_forever(), name="relayops-agent-worker")
            app.state.worker_task = worker_task
        try:
            yield
        finally:
            if worker_task is not None:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)
                app.state.worker_task = None
            if worker is not None:
                await worker.close()
            await runtime.close()
            close_source = getattr(source, "close", None)
            if close_source is not None:
                await close_source()
            if knowledge_repository is not None:
                await knowledge_repository.close()

    app = FastAPI(title="RelayOps Agent Runtime", version="0.2.0", lifespan=lifespan)
    app.state.runtime = runtime
    app.state.verifier = verifier
    app.state.worker = worker
    app.state.worker_task = None

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        """存活探针：进程能响应即视为存活。"""
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready() -> dict[str, str]:
        """就绪探针：启用 Worker 时要求轮询和 LangGraph Checkpointer 都健康。"""
        task = app.state.worker_task
        if worker is not None and (task is None or task.done()):
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="agent worker is not running")
        if worker is not None:
            checkpoint_ready = getattr(worker.runner, "checkpoint_ready", None)
            if checkpoint_ready is not None and not await checkpoint_ready():
                raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="langgraph checkpoint is not ready")
        return {"status": "ready"}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def prometheus_metrics() -> str:
        """导出低基数 Agent 指标，供 Prometheus 抓取调查与工具调用健康度。"""
        return metrics.prometheus()

    @app.post("/api/v1/runs", response_model=RunView, status_code=status.HTTP_202_ACCEPTED, dependencies=[Depends(require_internal_token)])
    async def start_run(request: StartRunRequest, wait: bool = Query(default=False)) -> RunView:
        """启动一次事故调查；wait=true 时同步等到图执行结束，供测试与演示使用。"""
        validate_callback(request.callback_url)
        if wait:
            return await app.state.runtime.execute_and_wait(request)
        return await app.state.runtime.start(request)

    @app.get("/api/v1/runs/{run_id}", response_model=RunView, dependencies=[Depends(require_internal_token)])
    async def get_run(run_id: UUID) -> RunView:
        """查询演示 Runtime 中的 Run 视图；持久化事实仍以 Core 为准。"""
        run = await app.state.runtime.get(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="run not found")
        return run

    @app.post("/api/v1/verifications", status_code=status.HTTP_202_ACCEPTED, dependencies=[Depends(require_internal_token)])
    async def start_verification(request: StartVerificationRequest, background: BackgroundTasks) -> dict[str, str]:
        """异步启动只读恢复验证，检查动作后 SLO 是否回到健康区间。"""
        validate_callback(request.callback_url)
        background.add_task(app.state.verifier.verify, request)
        return {"status": "accepted", "tool_call_id": str(request.tool_call_id)}

    return app


app = create_app()
