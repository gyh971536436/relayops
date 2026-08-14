# RelayOps

AI 原生故障协同与安全执行平台。

本项目由 `llfcchat` 的分布式即时通信思想演进而来，面向研发团队故障响应场景，将实时协作、可靠消息、Agent 诊断、RAG、工具调用、人工审批、可观测性和评测整合为一个可运行、可压测、可解释的完整系统。

当前已实现：Go 实时协作 Core、PostgreSQL/Redis、Transactional Outbox、Kafka/Redpanda Relay、Consumer Group、Inbox 幂等读模型投影、Retry/DLQ、告警 Webhook，以及 FastAPI + 自研 asyncio 层级式多 Agent。Agent Worker 通过持久任务、租约和阶段 Checkpoint 支持崩溃恢复；诊断后的修复提案通过人工审批和白名单 Executor 幂等回滚，再由持久 Verification Task 验证 SLO 恢复。

## 文档入口

从 [`docs/tutorial/00-阅读指南与项目总览.md`](docs/tutorial/00-阅读指南与项目总览.md) 开始，按照编号顺序阅读和实施。

- [Phase 5～14 完整升级方案](docs/RELAYOPS-UPGRADE-PLAN.md)
- [Phase 1 技术说明](docs/PHASE1.md)
- [Phase 1 验收步骤](docs/ACCEPTANCE.md)
- [Phase 1 API 与事件契约](docs/API-CONTRACT.md)
- [Phase 2 可靠消息验收](docs/PHASE2.md)
- [Phase 3 多 Agent 诊断验收](docs/PHASE3.md)
- [Phase 4 安全执行闭环验收](docs/PHASE4.md)
- [Phase 5 真实告警入口](docs/PHASE5.md)
- [Phase 6 Durable Agent Runtime](docs/PHASE6.md)
- [Phase 7 Tool Governance](docs/PHASE7.md)
- [Phase 8 Skill Runtime](docs/PHASE8.md)
- [Phase 9 Read-only MCP](docs/PHASE9.md)
- [Phase 10 Evaluation Harness](docs/PHASE10.md)
- [Phase 11 Agent Trace 与可观测性](docs/PHASE11.md)
- [Phase 12 Feedback 与受控演进](docs/PHASE12.md)
- [Phase 13 安全异步执行与 RBAC](docs/PHASE13.md)
- [Agent Harness 深度优化实施手册](docs/AGENT-HARNESS-OPTIMIZATION.md)
- [告警风暴与高并发 Incident Agent 升级路线](docs/ALERT-STORM-INCIDENT-PLATFORM-UPGRADE.md)
- [告警风暴升级 Phase 1：流式接入与归一化](docs/ALERT-STORM-PHASE1.md)
- [告警风暴升级 Phase 2：分组、抑制与 Incident 关联](docs/ALERT-STORM-PHASE2.md)
- [告警风暴升级 Phase 3：公平调度、Fencing 与过载保护](docs/ALERT-STORM-PHASE3.md)
- [告警风暴升级 Phase 4：LangGraph 动态调查与 Shadow 验证](docs/ALERT-STORM-PHASE4.md)
- [告警风暴升级 Phase 5：团队路由与集群实时协作](docs/ALERT-STORM-PHASE5.md)
- [本地运行、测试与故障排查](docs/RUN-AND-TEST.md)
- [后端升级 Phase 5：异步执行与恢复](docs/backend-upgrades/PHASE5-异步执行与恢复.md)
- [后端升级 Phase 7：连接池与水平扩展](docs/backend-upgrades/PHASE7-连接池与水平扩展.md)
- [后端升级 Phase 8：Kafka/Redpanda Consumer 闭环](docs/backend-upgrades/PHASE8-Kafka消费者闭环.md)
- [简历与面试准备资料](docs/interview/README.md)
- [Phase 1 架构边界](docs/adr/001-phase-1-boundaries.md)
- [层级式多 Agent 架构决策](docs/adr/002-hierarchical-multi-agent.md)

## 快速启动

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

访问 `http://localhost:3000`，使用 `demo@relayops.local / relayops-demo` 登录。详细验收见上方文档。

没有 Docker 也可以先运行 `make test` 完成代码级验收；完整消息队列、数据库和多实例演示需要 Docker/Podman，具体见[运行与测试指南](docs/RUN-AND-TEST.md)。

## 目录规划

```text
relayops/
├── apps/                    # 前端应用（编码阶段创建）
├── services/                # Go Core、Python Agent、演示服务
├── packages/                # 协议、事件契约和生成 SDK
├── deploy/                  # Docker Compose 与可观测性配置
├── tests/                   # 集成、E2E、故障和 Agent 评测
├── benchmarks/              # 压测脚本、数据与报告
└── docs/
    ├── tutorial/            # 主教程
    ├── adr/                 # 架构决策记录
    └── interview/           # 简历与面试材料
```

## 项目边界

第一版只操作 Docker 中的演示业务，不连接真实生产 Kubernetes、数据库或云账户。所有高风险工具必须经过审批、幂等校验与审计。
