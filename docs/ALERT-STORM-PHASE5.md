# 告警风暴升级阶段 5：团队路由与集群实时协作

## 交付结果

阶段 5 补齐了“告警形成 Incident 后由谁负责、谁能操作、不同 Core 实例如何协作”的闭环，但刻意不建设注册、SSO 和企业通讯录。

核心设计是两条数据面分离：

- PostgreSQL 中的 `incident_participants`、`RoomEvent` 和 `room_seq` 是成员权限与事件历史的事实源。
- Redis Presence 与 Pub/Sub 只提供可丢失、可重建的在线状态和低延迟跨实例通知。

因此，Redis 广播失败不会回滚已经提交的 Incident；客户端通过 HTTP Cursor Replay 修复丢失。

## 路由与升级原理

Incident 创建事务按 `tenant + service + environment + severity` 查询规则，先比较优先级，再比较精确匹配维度数量。命中结果会固化到 `incident_assignments`，避免规则后续修改偷偷改变历史归属。

演示数据包含：

- `commerce-oncall`：负责 `default/order-service/*`；
- `platform`：兜底团队；
- Commander、On-call Responder、Observer 三种房间角色；
- 作为非人类参与者展示、但不取得用户权限的 AI Coordinator；
- SEV1 立即加入平台团队；
- SEV2 15 分钟后通知 Team Lead。

延迟升级写入 `incident_escalations`。所有 Core 都可以扫描到期任务，但 `FOR UPDATE SKIP LOCKED` 保证一条升级只被一个实例抢到。参与者变更、升级状态和审计事件在一个事务提交。

## RBAC 边界

Participant 角色只有 `COMMANDER / RESPONDER / OBSERVER`。只有系统 `ADMIN` 或当前 Incident 的 `COMMANDER` 能邀请、移除和改角色；非成员管理员可执行应急救援。成员变更先锁定 Incident，因此两个 Commander 并发降级/退出也不能绕过“至少保留一名 Commander”的约束。每次操作都会追加 `incident.participant_*` RoomEvent。

审批是两层授权：用户必须是当前 Incident 的 `COMMANDER/RESPONDER`，L3 高风险操作还必须具备系统 `APPROVER/ADMIN` 角色。Presence、前端按钮或单独的系统角色都不能越过 Incident 边界。

前端只展示服务端返回的结果，不自行推断权限。Presence 也不参与任何授权判断。

## 实时与恢复协议

1. 浏览器先建立 WebSocket，使 Hub 开始接收新事件。
2. 连接成功后，浏览器用连接前的 `room_seq` 通过 HTTP 分页补拉。
3. 补拉与实时事件可能重叠，前端用 `event_id` 去重、用 `room_seq` 排序；重连 Cursor 只推进到“连续无缺口”的最高序号，不能使用乱序到达的最大序号。
4. WebSocket 只处理新事件，历史事件永远不进入每连接 128 条的 Hub 队列。
5. 队列满会断开慢客户端，避免一个连接拖住整个热点房间；重连后按 Cursor 修复。
6. 跨实例事件可能短暂乱序，服务端只按 Event ID 去重，不用“最大序号”误删迟到的新事件。

## API

```text
GET    /api/v1/incidents/{incidentID}/collaboration
POST   /api/v1/incidents/{incidentID}/participants
PATCH  /api/v1/incidents/{incidentID}/participants/{userID}
DELETE /api/v1/incidents/{incidentID}/participants/{userID}
GET    /api/v1/incidents/{incidentID}/events?after_seq=0&limit=100
```

邀请请求示例：

```json
{"user_id":"用户 UUID","role":"RESPONDER"}
```

## 验收

### 无容器的静态验收

```bash
cd services/core
GOCACHE=/tmp/relayops-go-cache go test ./...

cd ../../apps/web
npm run build
```

覆盖点包括：RBAC 角色边界、慢消费者淘汰、远端事件不回环、双 Hub 跨实例投递、乱序事件保留和重复事件过滤。

### 有 Docker 时的双实例验收

```bash
docker compose -f compose.yaml -f compose.cluster.yaml up -d --build
docker compose -f compose.yaml -f compose.cluster.yaml ps
curl http://localhost:8080/health/ready
curl http://localhost:8081/health/ready
```

分别让两个 WebSocket 客户端连接 `8080` 和 `8081` 的同一 `room_id`，再向任一 Core 发送消息；两边应收到相同 `event_id/room_seq`。可以用 `services/core/cmd/wsload` 建立连接。

断开一个客户端、连续发消息后重连，检查 `events?after_seq=<断线前序号>` 返回严格递增且无缺口的事件。让一个客户端停止读取并持续发布超过队列上限，慢连接应断开，正常连接继续收到消息。

## 故障恢复

- Redis Pub/Sub 短暂不可用：业务事务和 RoomEvent 已提交；订阅协程按上限 5 秒的指数退避自动重订阅，丢失窗口由 HTTP Replay 修复。
- 某个 Core 宕机：客户端指数退避连接其他实例，使用最后 Cursor 补拉。
- 升级 Worker 中途退出：未提交事务回滚，租约行仍是 `PENDING`，其他实例下次扫描接管。
- 重复广播：WebSocket 近期 ID 窗口与前端 Event ID 投影共同去重。
- 两个 Core 首次同时启动：PostgreSQL Advisory Lock 串行执行 schema migration，避免重复应用同一版本。

这里没有声称完成真实双机压测；需要 Docker 环境后按上述步骤记录吞吐、P95 和断线恢复时间，阶段 6 再形成容量结论。
