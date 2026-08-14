# 告警风暴阶段 0 基准

这里保存不会依赖 Docker 的固定 Dataset 生成器，以及可选的本地 Core 入口基线工具。

## 离线基线

```bash
make test-storm
make storm-baseline
```

默认参数为 `seed=20260814`、`scale=10`，生成：

```text
benchmarks/reports/fixtures/alert-storm-v1.jsonl
benchmarks/reports/fixtures/alert-storm-v1.expected.json
benchmarks/reports/storm-phase0-baseline.json
```

固定场景包括：

- 同一事件精确重复投递；
- 同一服务多实例告警；
- PostgreSQL 到 Gateway 的上下游连锁告警；
- RESOLVED 比 FIRING 更早到达；
- 事件时间明显早于接收时间；
- 热点租户与普通租户混合流量。

离线报告冻结 Dataset Hash 和当前 `source + fingerprint` 语义下的预期任务放大，不代表真实 HTTP QPS。生成器自身速度单独放在 `generation` 字段，禁止写入简历性能成果。

## 本地 Core 在线基线

先启动 Core 所需基础设施，再执行：

```bash
make storm-baseline-live
```

或自定义：

```bash
python3 -m benchmarks.storm.baseline \
  --mode live \
  --base-url http://localhost:8080 \
  --token local-alert-webhook-secret \
  --namespace phase0-manual-01 \
  --concurrency 8
```

`namespace` 会附加到旧告警 Source，避免不同基准运行互相复用历史记录；同一次运行内的重复投递仍保持相同 Source/Fingerprint。

在线模式会真实写入本地数据库。重复使用相同 namespace 会复用历史告警，因此正式对比时应使用干净数据库或新的 namespace，并在报告中记录条件。

当前 Alert Webhook 尚未进入告警 Topic，所以 Consumer Lag 会明确记为 `not_instrumented`；AgentRun 和 WebSocket 也不属于这个入口基线。阶段 1 和阶段 6 再分别补齐流式 Lag 与端到端压测。
