# Phase 5：真实告警入口

## 已实现

- `POST /internal/v1/alerts` 使用独立 `X-RelayOps-Alert-Token`。
- `alerts` 表保存来源、fingerprint、状态、标签、注释、原始 Payload 和关联 Incident。
- 同一 `source + fingerprint` 重试更新 `last_seen_at`，不重复创建 Incident 或 RoomEvent。
- Alert、Incident、Room、RoomEvent 和 Outbox 在同一 PostgreSQL 事务中提交。
- FIRING 首次创建 Incident；RESOLVED 只产生 `alert.resolution_candidate`，不自动宣告业务恢复。
- 已关闭 Incident 对应的 Alert 再次 FIRING 时会创建新的 Incident 并重新关联。
- Payload 限制为 64 KiB，输入做标准化和字段校验。

## 事件

```text
alert.received
alert.refired
alert.resolution_candidate
```

## 验收

完整 Compose 环境运行：

```bash
./scripts/acceptance.sh
```

脚本会重复提交同一 Alert，验证第一次创建 Incident，第二次返回同一个 Incident 且不产生重复变化。

## 当前边界

- 只提供通用内部 Webhook，尚未实现 Alertmanager/PagerDuty 专用 Adapter。
- RESOLVED 告警需要 Verification 或人工确认，不直接修改 Incident 状态。
- 默认将 Demo User 作为自动创建 Incident 的 Commander；生产版需要服务所有权和 On-call 路由。
