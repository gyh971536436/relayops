# Phase 3：层级式多 Agent 只读诊断

Phase 3 已实现 Coordinator + Metrics/Logs/Deploy/Runbook Specialist 的并行调查链路。它只读取证据并提出建议，不执行回滚等写操作。

## 架构

```text
Go Core / PostgreSQL AgentRun + AgentStep
        │ HTTP start / internal callback
        ▼
FastAPI Agent Runtime
        │
        ▼
LangGraph Coordinator
├─ Metrics Agent  ─┐
├─ Logs Agent     ─┼─> Evidence Aggregator -> Coordinator Diagnosis
├─ Deploy Agent   ─┤
└─ Runbook Agent  ─┘
        │
        ▼
Demo order-service / Hybrid Runbook Search
```

## 关键设计

- 四个 Specialist 使用 LangGraph 并行分支，统一返回结构化 `InvestigationResult`。
- 单分支失败转换为 `PARTIAL`，不会直接取消其他调查分支。
- Evidence Aggregator 只做确定性去重和来源绑定，不让模型重写原始证据。
- Coordinator 的诊断只允许引用已存在的 `evidence_id`。
- Go Core 是 AgentRun/AgentStep 和房间时间线的持久化事实来源；Python 内存仓库只用于本地独立运行。
- 内部回调使用共享 Token，`(agent_run_id, step_key)` 唯一约束保证重复回调不产生重复时间线事件。
- 默认 `deterministic` Reasoner 保证没有 API Key 也能复现；`openai` 模式使用 Responses API 和 Pydantic Structured Output。

## 故障实验

`demo-order` 支持 `healthy` 和 `v42-regression`。后者稳定产生约 33% 的 500，并记录区域货币归一化错误。指标、日志和发布接口返回由业务函数执行产生的计数，而不是前端写死结果。

```bash
curl -X POST http://localhost:8090/api/demo/fault \
  -H 'Content-Type: application/json' \
  -d '{"mode":"v42-regression"}'
```

## 无 Docker 验收

```bash
cd services/demo-order
GOCACHE=/tmp/relayops-demo-gocache go test ./...

cd ../agent
../../.venv/bin/pytest -q

cd ../core
GOCACHE=/tmp/relayops-gocache go test ./...
GOCACHE=/tmp/relayops-gocache go vet ./...
```

Agent API 可独立启动：

```bash
make demo-order
AGENT_OBSERVABILITY_MODE=http make agent
```

## 完整集成验收

有 Docker/Colima 后执行 `docker compose up --build`。页面选择 Incident，点击 `Start AI investigation`，验收：

1. Incident 自动进入 `INVESTIGATING`。
2. 时间线出现 `agent.run.started`。
3. Metrics、Logs、Deploy、Runbook 四个步骤陆续完成。
4. Evidence Aggregator 返回带来源的证据集合。
5. Coordinator 返回根因假设、置信度、证据 ID 和只读处置建议。
6. 刷新页面后 AgentRun/Step 仍能从 PostgreSQL 恢复。

## 可选真实模型

```bash
export AGENT_REASONER_MODE=openai
export OPENAI_API_KEY=...
export OPENAI_MODEL=<支持 Structured Output 的模型>
make agent
```

模型名不在仓库中硬编码，由部署环境明确选择。面试演示建议保留 deterministic 兜底，避免网络或额度导致演示失败。
