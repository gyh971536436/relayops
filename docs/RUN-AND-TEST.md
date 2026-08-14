# RelayOps 本地运行与测试

## 1. 最推荐：使用 Docker Compose

需要 Docker Desktop（Windows/macOS）或 Docker Engine（Linux），建议至少 8 GB 可用内存。项目会启动 PostgreSQL/pgvector、Redis、Redpanda、Core、Agent、Executor、演示订单服务和前端。

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Windows PowerShell 的复制命令是：

```powershell
Copy-Item .env.example .env
docker compose up -d --build
docker compose ps
```

所有服务显示 `running/healthy` 后访问：

- 前端：`http://localhost:3000`
- Core 就绪检查：`http://localhost:8080/health/ready`
- Agent 就绪检查：`http://localhost:8000/health/ready`
- Prometheus：`http://localhost:9090`
- Grafana：`http://localhost:3001`

演示账号：`demo@relayops.local / relayops-demo`。

查看日志和停止服务：

```bash
docker compose logs -f core agent alert-consumer
docker compose down
```

若要连同本地数据库数据一起清空，明确确认不需要数据后再执行 `docker compose down -v`。

## 2. 完整功能验收

服务启动后，在 macOS/Linux、WSL 或 Git Bash 中执行：

```bash
make smoke
```

脚本会验证健康检查、登录、消息幂等、Cursor 补拉、告警幂等、Durable Agent Task、Trace、审批、异步执行和 Agent Metrics。最终应看到：

```text
PASS: collaboration, alert, durable agent, trace, metrics and asynchronous execution
```

阶段 5 双 Core 验收：

```bash
docker compose -f compose.yaml -f compose.cluster.yaml up -d --build
curl http://localhost:8080/health/ready
curl http://localhost:8081/health/ready
```

## 3. 没有 Docker：先做代码级验收

代码测试不需要 PostgreSQL、Redis、Redpanda 或 OpenAI Key。需要 Go 1.26、Python 3.12、Node.js 22。

首次安装依赖：

```bash
python3.12 -m venv .venv
./.venv/bin/pip install -r services/agent/requirements.txt pytest==9.1.1 pytest-asyncio==1.4.0
cd apps/web && npm ci && cd ../..
```

Windows PowerShell 使用：

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install -r services\agent\requirements.txt pytest==9.1.1 pytest-asyncio==1.4.0
Set-Location apps\web; npm ci; Set-Location ..\..
```

分别执行：

```bash
make test
make test-storm

# 或按服务定位失败：
cd services/core && go test ./... && go vet ./... && cd ../..
cd services/executor && go test -race ./... && cd ../..
cd services/demo-order && go test ./... && cd ../..
cd services/agent && ../../.venv/bin/pytest -q && cd ../..
cd apps/web && npm test && cd ../..
python3 -m unittest benchmarks.storm.test_storm
```

Windows 将 `../../.venv/bin/pytest` 替换为 `..\..\.venv\Scripts\pytest.exe`；`-race` 在部分 Windows 环境不可用时可先运行普通 `go test ./...`。

## 4. 不使用容器运行完整系统

可以，但必须自行提供 PostgreSQL 16 + pgvector、Redis 7 和 Redpanda/Kafka，并把 `.env.example` 中的连接地址改成真实地址。默认 `ALERT_ASYNC_ENABLED=false` 时，可以暂时不启动 Redpanda、Relay 和 Consumer，只演示同步告警链路。

服务启动顺序建议为：

```text
PostgreSQL/pgvector + Redis
  → demo-order
  → executor
  → Core
  → Agent Worker
  → Web
```

`.env` 不会被 Go/Python 自动读取，需要由 IDE 配置环境变量，或在 Bash 中先执行 `set -a; source .env; set +a`。相比逐个安装中间件，Windows 上更建议使用 Podman Desktop 或 WSL2 中的 Docker Engine。

## 5. 常见问题

- `port is already allocated`：检查 3000、5432、6379、8000、8070、8080、8090、9090 是否被占用。
- Core 不就绪：先看 PostgreSQL/Redis 是否 healthy，再看 `docker compose logs core`。
- Consumer 连接失败：容器内 Kafka 地址必须是 `redpanda:9092`；宿主机客户端使用 `localhost:9092`。
- 远程部署前端仍访问 localhost：修改 `.env` 的 `NEXT_PUBLIC_API_BASE/NEXT_PUBLIC_WS_BASE` 后重新执行 `docker compose build web`；这两个地址在前端构建时固化。
- WebSocket 离线：确认 Core 就绪、浏览器访问的是 8080，并重新登录刷新 Token。
- Agent 停在 `PENDING`：检查 `agent` 的 `/health/ready` 和 Agent 日志，确认 Worker 没有退出。
