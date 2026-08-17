# 阶段 6：受治理的 Remediation 闭环

## 1. 目标

把“诊断建议”和“产生副作用”彻底分开，形成可恢复、可审计、不会因重试而重复回滚的链路：

```text
Diagnosis -> ActionProposal -> Policy Gate -> Core Approval
          -> ExecutionTask -> Executor -> UNKNOWN_OUTCOME 对账
          -> Verification（命令 / 状态 / SLO 三层）
```

LangGraph 的 Interrupt 只表示图暂停的位置，Core 的 Approval 表是唯一审批事实，Executor 只接受 Core 创建的 ExecutionTask。

## 2. 已完成的实现

### 2.1 版本化提案和策略门

- `ActionProposal` 增加规范化字段、稳定 SHA-256、过期判断和证据绑定。
- `services/agent/app/policy.py` 固定写工具 Allow-list、风险等级、参数和前置条件；模型不能通过文本把只读调查提升成写操作。
- 识别“忽略指令、绕过审批、直接执行”等 Prompt Injection 时直接弃权。
- Core 新增 `proposal_json` 快照，并通过迁移 021 建立哈希索引；审批读取快照重新计算哈希。
- 修改参数使用 `NextActionProposal` 生成新版本和新哈希，旧审批不能复用。

### 2.2 Interrupt 与 Core Approval

- 动态图的审批中断携带 `approval_id` 预留位、完整提案和 `proposal_hash`。
- 恢复必须提供审批 ID；若已有提案，则校验恢复载荷的哈希与持久化提案一致。
- `approval_mode=core` 仍由 Core 创建 RemediationProposal，避免 LangGraph 和 Core 各自产生一套审批事实。
- Core 审批同时检查角色、事故状态、提案哈希、版本过期时间、风险等级和固定动作类型。

### 2.3 幂等、未知结果和验证

- 执行幂等键为 `SHA256(proposal_id | version | action_type | target)`，同一版本重复提交只产生一个 ExecutionTask。
- Executor 超时或响应解析失败继续进入 `UNKNOWN_OUTCOME`，由 Lookup/目标服务记录对账；禁止把超时直接当成未执行。
- VerificationResult 明确区分 `command_succeeded`、`state_converged`、`slo_recovered` 和验证窗口，`recovered` 只有三者同时满足才为真。

## 3. 验收结果

| 检查 | 结果 |
|---|---:|
| Agent 全量 pytest | 93 passed |
| Core 全量 go test | passed |
| 提案哈希/参数篡改 | passed |
| 过期/证据未绑定 | passed |
| Prompt Injection / 未注册写工具 | passed |
| `git diff --check` | passed |

阶段 6 没有虚构线上性能增益；真正的并发、延迟和成本对比放到阶段 7 的固定压测和 Replay 报告中。

## 4. 面试可讲的关键不变量

1. Approval 是业务事实，Interrupt 不是审批数据库。
2. Checkpoint 解决“从哪里恢复”，幂等键和对账解决“副作用是否已经发生”。
3. HTTP 200 只代表 Executor 收到并处理了请求，不代表业务 SLO 已恢复。
4. Agent 只拥有提案权；Policy、Core、Executor 和目标服务共同构成安全边界。
5. 同一幂等键携带不同参数必须冲突，不能把第二个请求伪装成成功重放。
