# RelayOps 共享契约

`alert-envelope-v1.schema.json` 是告警源适配后的共享契约。Go 类型和校验规则位于 `services/core/internal/domain/alerts.go`，阶段 1 已通过 `/internal/v1/alert-events` 接入 Redpanda 流水线。

现有 `POST /internal/v1/alerts` 仍接收旧 `AlertInput`；`ALERT_ASYNC_ENABLED=true` 时通过以下映射进入 V1 流水线：

| AlertEnvelopeV1 | 旧 AlertInput |
|---|---|
| `source` | `source` |
| `legacy_fingerprint`，为空时使用 `source_event_id` | `fingerprint` |
| `status` | `status` |
| `service` | `service_name` |
| `environment` | `environment` |
| `severity` | `severity` |
| `annotations.summary` | `title` |
| `labels` | `labels` |
| `annotations` | `annotations` |

契约原则：

- `event_id` 标识一次逻辑事件；同一事件重投时保持不变。
- `idempotency_key` 当前定义为 `source + source_event_id` 的稳定哈希输入，不包含接收时间。
- `received_at` 用于观察传输延迟，不参与事件身份判断。
- 原始供应商 Payload 不直接进入模型；Adapter 负责限长、脱敏和结构化。
