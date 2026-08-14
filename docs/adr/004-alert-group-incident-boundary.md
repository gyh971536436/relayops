# ADR-004：AlertEvent、AlertGroup、Incident 与 Room 边界

## 状态

已接受。阶段 0 只冻结契约；`AlertGroup` 的数据库实现留在升级阶段 2。

## 背景

现有告警入口以 `source + fingerprint` 幂等更新 `alerts`，首次 FIRING 会创建 Incident 和 Room。这能证明入口闭环，但微服务故障可能同时产生实例级重复告警、上下游连锁告警和乱序恢复事件。如果继续让每个 fingerprint 独立建 Incident，会放大房间、通知和 AgentRun 数量。

## 决策

采用四层领域模型：

```text
AlertEvent → AlertGroup → Incident → Room
```

- `AlertEvent` 是不可变的原始事实，以 `source + source_event_id` 幂等，可回放但不原地覆盖。
- `AlertGroup` 是确定性分组策略在一个时间窗口内形成的操作单元。
- `Incident` 是需要独立负责人、调查、审批、处置和恢复验证的业务故障。
- `Room` 是 Incident 的实时协作投影，不是告警存储或任务队列。

阶段 1 允许将新 Envelope 适配回现有 `AlertInput`；阶段 2 才引入 AlertGroup，并将“首次告警直接建 Incident”切换为“Group 形成后创建或关联 Incident”。

## 不变量

- 一条 AlertEvent 最多属于一个 AlertGroup，原始事件永不因分组或抑制而删除。
- 一个 AlertGroup 在同一时刻最多指向一个主要 Incident；多个 Group 可以属于同一 Incident。
- 一个 Incident 只有一个主要 Room，但可以有多次 AgentRun。
- RESOLVED 只表示信号恢复，不能直接关闭 Incident。
- 分组、关联、抑制、合并和拆分都必须记录策略版本、输入摘要与原因。
- 第一版自动关联由确定性规则完成；LLM 只能提出候选建议。

## 备选方案

### 一条告警对应一个 Incident

实现简单，但会在告警风暴中放大数据库写入、房间、通知和 Agent 调查，否决。

### LLM 直接聚类和合并 Incident

对未知文本更灵活，但结果难以重放、解释和设置强一致约束，第一版否决。后续只允许 LLM 生成候选，并经过规则或人工确认。

## 影响

- 后续需要不可变 AlertEvent、版本化 Group Key、时间窗口和 Correlation Decision。
- 压测需要同时报告原始事件数、Group 数、Incident 数和任务放大率。
- 前端需要分别展示原始告警、告警组和 Incident，而不是把三者混为一体。
