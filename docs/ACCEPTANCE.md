# Phase 1 验收说明

## 1. 自动验收

安装并启动 Docker Desktop 后，在项目根目录执行：

```bash
cp .env.example .env
docker compose up --build -d
./scripts/acceptance.sh
```

脚本通过会输出：

```text
PASS: health, authentication, incident query, message idempotency and cursor sync
```

## 2. 页面验收

打开 `http://localhost:3000`，使用：

```text
demo@relayops.local
relayops-demo
```

检查：

1. 能看到种子 Incident。
2. 打开两个浏览器窗口，发送消息后另一窗口实时收到。
3. 断开一个窗口网络，另一窗口发送消息；恢复后事件能够补齐。
4. 重复提交相同 `client_message_id`，返回同一个 Event ID 且 `created=false`。
5. 点击 Start investigation，两个窗口均收到状态事件。

## 3. 代码质量验收

```bash
cd services/core && go test ./... && go vet ./...
cd ../../apps/web && npm run lint && npm test
```

## 4. WebSocket 基础压测

先从登录响应取得 Access Token 和 Incident 的 Room ID，然后执行：

```bash
cd services/core
go run ./cmd/wsload -token "$TOKEN" -room "$ROOM_ID" -connections 1000 -duration 60s
```

记录连接成功数、失败数、CPU、内存和 Redis Presence。先从 100 连接阶梯增加，不把目标数字提前写成实测结果。

## 5. 团队路由与双 Core 实时协作

完整说明见 `docs/ALERT-STORM-PHASE5.md`。使用 `compose.cluster.yaml` 启动第二个 Core 后，验证同一 Room 的两个客户端能跨 `8080/8081` 收到相同事件；再验证断线 HTTP Cursor 补拉、重复去重、慢连接淘汰和 Participant RBAC。
