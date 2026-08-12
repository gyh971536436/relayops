# RelayOps 简历与面试准备资料

这套资料只描述当前仓库能够用代码、测试或设计文档证明的能力。`已实现`、`设计取舍`和`未来规划`必须在面试中明确区分。

## 推荐使用顺序

1. 阅读 [`01-简历项目描述.md`](01-简历项目描述.md)，选出与你真实参与程度匹配的简历表述。
2. 使用 [`02-项目讲解稿.md`](02-项目讲解稿.md) 练习 30 秒、1 分钟和 3 分钟介绍。
3. 使用 [`03-后端与分布式面试题.md`](03-后端与分布式面试题.md) 准备后端主线。
4. 使用 [`04-Agent与安全执行面试题.md`](04-Agent与安全执行面试题.md) 准备 AI/Agent 主线。
5. 使用 [`05-拓展方案与架构演进.md`](05-拓展方案与架构演进.md) 应对“当前系统有什么问题、如何上生产”。
6. 使用 [`06-面试官视角与反问清单.md`](06-面试官视角与反问清单.md) 做反向审视和模拟面试。
7. 使用 [`07-证据索引与验证.md`](07-证据索引与验证.md) 回到代码验证每项表述。
8. 使用 [`08-项目八股与回答.md`](08-项目八股与回答.md) 进行最后的概念复习和模拟回答。
9. 使用 [`08-RelayOps必背八股完整答案.md`](08-RelayOps必背八股完整答案.md) 练习按项目触发顺序整理的 60 道完整答案。
10. 阅读 [`Phase 8 Kafka 消费者闭环`](../backend-upgrades/PHASE8-Kafka消费者闭环.md)，掌握 Consumer、Inbox、Offset、Retry 和 DLQ 的实际落点。

## 面试表达原则

- 先说业务问题，再说技术方案，最后说异常语义和取舍。
- 不把“使用过某组件”当成亮点，重点解释为什么用、哪里会失败、如何恢复。
- 不宣称 Exactly Once。项目实现的是“数据库原子写入 + 至少一次发布 + 幂等消费原语”。
- 不把 WebSocket 描述成可靠消息系统。它是低延迟投影，PostgreSQL 事件日志才是事实来源。
- 不把 Agent 描述成全自动运维。Agent 只负责调查和提案，高风险副作用由人工审批和确定性 Executor 控制。
- 没有真实压测数据时，不在简历中写连接数、QPS、P99 或性能提升百分比。

## 资料对应的项目主线

```text
Incident 实时协作
  → RoomEvent / room_seq / WebSocket / 游标补拉
  → Transactional Outbox / Relay / Kafka
  → Coordinator + Specialist Agents 并行调查
  → Evidence Aggregator + 带来源诊断
  → ToolCall + Approval + Executor
  → Verification Agent 验证业务恢复
  → Health/Readiness + Worker Heartbeat 监测运行健康
  → Kafka Consumer Group + Inbox + Read Model + Retry/DLQ
```

## 当前验证状态

在 2026-08-11 的本地验证中：

- Go Core、Executor、demo-order 测试通过。
- Python Agent 测试通过。
- Web 前端生产构建及 1 个渲染测试通过。
- Core、Executor、demo-order 与 Agent 测试通过；健康监测改动后 Core `go test ./...` 通过。
- 已增加 `service_heartbeats`、Worker healthcheck、Core readiness 联合依赖检查和 Compose 探针。
- 本次没有运行依赖 Docker Compose 的完整验收和 WebSocket 压测，因此不能把相关目标值当作实测成绩。
