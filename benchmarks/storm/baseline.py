"""记录阶段 0 告警入口基线。

offline 模式不依赖基础设施，冻结 Dataset 及现有 source+fingerprint 的任务放大基线。
live 模式显式向本地 Core 发送数据，用于记录 HTTP 延迟和实际 Incident 数。
无法从当前系统获取的 Lag/Agent/WebSocket 指标会标为 not_instrumented，绝不填零冒充。
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import platform
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from statistics import mean
from typing import Any

from .generator import GeneratedStorm, generate_storm, write_storm

ROOT = Path(__file__).resolve().parents[2]


def _display_path(path: Path) -> str:
    """把 Fixture 路径显示为相对仓库根的路径，便于报告跨机器复现。"""
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return str(path)


def _git_metadata() -> dict[str, Any]:
    """记录生成基线时的 commit 与工作区脏状态，锁定评测对照点。"""
    def run(*args: str) -> str:
        """执行 git 查询；仓库不可用时返回 unknown，避免基线命令失败。"""
        try:
            return subprocess.check_output(args, cwd=ROOT, text=True, stderr=subprocess.DEVNULL).strip()
        except (OSError, subprocess.CalledProcessError):
            return "unknown"
    status = run("git", "status", "--porcelain")
    return {"commit": run("git", "rev-parse", "HEAD"), "worktree_dirty": bool(status and status != "unknown")}


def _percentile(values: list[float], percentile: float) -> float | None:
    """计算延迟分位数；空样本返回 None，避免把未采集指标填零冒充。"""
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * percentile)))
    return round(ordered[index], 3)


def _dataset_summary(storm: GeneratedStorm) -> dict[str, Any]:
    """汇总旧 fingerprint 放大倍数与阶段 2 期望 Incident 数，冻结入口语义基线。"""
    unique_events = {item["event_id"] for item in storm.events}
    legacy_keys = {(item["source"], item["legacy_fingerprint"]) for item in storm.events}
    expected_groups = {item["expected_group_id"] for item in storm.expectations}
    expected_incidents = {item["expected_incident_id"] for item in storm.expectations if item["expected_incident_id"]}
    firing_keys = {
        (item["source"], item["legacy_fingerprint"])
        for item in storm.events if item["status"] == "FIRING"
    }
    return {
        "deliveries": len(storm.events),
        "unique_alert_events": len(unique_events),
        "duplicate_deliveries": len(storm.events) - len(unique_events),
        "legacy_unique_fingerprints": len(legacy_keys),
        "legacy_projected_incidents": len(firing_keys),
        "expected_alert_groups_after_phase2": len(expected_groups),
        "expected_incidents_after_phase2": len(expected_incidents),
        "legacy_amplification_per_expected_group": round(len(firing_keys) / len(expected_groups), 4),
        "legacy_amplification_per_expected_incident": round(len(firing_keys) / len(expected_incidents), 4),
        "agent_runs": {"status": "not_measured", "reason": "当前告警入口不会自动启动 AgentRun"},
    }


def _legacy_payload(event: dict[str, Any], namespace: str) -> dict[str, Any]:
    """把风暴事件映射为阶段 0 Core 告警 webhook 载荷，隔离 live 命名空间。"""
    summary = str(event["annotations"].get("summary", "RelayOps storm alert"))
    return {
        "source": f"{event['source']}-{namespace}",
        "fingerprint": event["legacy_fingerprint"],
        "status": event["status"],
        "title": summary,
        "severity": event["severity"],
        "service_name": event["service"],
        "environment": event["environment"],
        "labels": event["labels"],
        "annotations": event["annotations"],
    }


def _post(base_url: str, token: str, namespace: str, event: dict[str, Any], timeout: float) -> dict[str, Any]:
    """向本地 Core 投递一条告警并记录 HTTP 延迟，用于 live 入口基线。"""
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}/internal/v1/alerts",
        data=json.dumps(_legacy_payload(event, namespace)).encode(),
        headers={"Content-Type": "application/json", "X-RelayOps-Alert-Token": token},
        method="POST",
    )
    started = time.perf_counter()
    status = 0
    body = b""
    error = None
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status, body = response.status, response.read()
    except urllib.error.HTTPError as exc:
        status, body, error = exc.code, exc.read(), str(exc)
    except (urllib.error.URLError, TimeoutError) as exc:
        error = str(exc)
    elapsed_ms = (time.perf_counter() - started) * 1000
    incident_id = None
    created = False
    try:
        decoded = json.loads(body or b"{}")
        incident = decoded.get("data", {}).get("incident", {})
        incident_id = incident.get("id")
        created = bool(decoded.get("data", {}).get("created_incident"))
    except (json.JSONDecodeError, AttributeError):
        pass
    return {"status": status, "elapsed_ms": elapsed_ms, "incident_id": incident_id, "created_incident": created, "error": error}


def _live(storm: GeneratedStorm, base_url: str, token: str, namespace: str, concurrency: int, timeout: float) -> dict[str, Any]:
    """并发把风暴打入 Core，测量入口吞吐、延迟和实际创建的 Incident 数。"""
    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(_post, base_url, token, namespace, item, timeout) for item in storm.events]
        results = [future.result() for future in futures]
    duration = time.perf_counter() - started
    latencies = [item["elapsed_ms"] for item in results]
    successes = [item for item in results if item["status"] in (200, 201)]
    statuses: dict[str, int] = {}
    for item in results:
        key = str(item["status"])
        statuses[key] = statuses.get(key, 0) + 1
    return {
        "duration_seconds": round(duration, 6),
        "throughput_events_per_second": round(len(results) / duration, 3) if duration else None,
        "latency_ms": {"mean": round(mean(latencies), 3), "p50": _percentile(latencies, .50), "p95": _percentile(latencies, .95), "p99": _percentile(latencies, .99)},
        "success_count": len(successes),
        "error_count": len(results) - len(successes),
        "status_codes": statuses,
        "created_incidents": sum(1 for item in results if item["created_incident"]),
        "observed_incident_ids": len({item["incident_id"] for item in results if item["incident_id"]}),
        "consumer_lag": {"status": "not_instrumented", "reason": "阶段 0 的现有 alert webhook 为同步数据库事务，尚未进入告警 Topic"},
        "websocket_delivery": {"status": "not_measured", "reason": "此命令只冻结告警入口基线"},
    }


def build_report(args: argparse.Namespace) -> dict[str, Any]:
    """生成阶段 0 基线报告：离线冻结 Dataset，live 模式额外记录入口延迟。"""
    generation_start = time.perf_counter()
    storm = generate_storm(scale=args.scale, seed=args.seed)
    generation_seconds = time.perf_counter() - generation_start
    fixtures_dir = args.output.parent / "fixtures"
    events_path, expected_path = write_storm(storm, fixtures_dir)
    dataset_hash = hashlib.sha256(events_path.read_bytes()).hexdigest()
    report: dict[str, Any] = {
        "schema_version": "storm-baseline/v2",
        "mode": args.mode,
        "generated_at_unix": int(time.time()),
        "git": _git_metadata(),
        "environment": {"python": platform.python_version(), "platform": platform.platform()},
        "dataset": {"seed": args.seed, "scale": args.scale, "sha256": dataset_hash, "events_path": _display_path(events_path), "expectations_path": _display_path(expected_path)},
        "generation": {"duration_seconds": round(generation_seconds, 6), "events_per_second": round(len(storm.events) / generation_seconds, 3) if generation_seconds else None},
        "current_semantics": _dataset_summary(storm),
        "measurements": {
            "consumer_lag": {
                "status": "not_instrumented",
                "reason": "阶段 2 尚未采集 Kafka Offset Lag，计划在阶段 6 的容量压测中补齐",
            },
            "database_pool": {"status": "not_measured", "reason": "offline 基线未启动 Core；live 模式由 /metrics 另行留档"},
            "websocket": {"status": "not_measured", "reason": "阶段 0 不修改实时链路"},
        },
    }
    if args.mode == "live":
        report["live_ingestion"] = _live(storm, args.base_url, args.token, args.namespace, args.concurrency, args.timeout)
    return report


def main() -> int:
    """命令行入口：写出 storm-phase0 基线 JSON，未采集指标标为 not_instrumented。"""
    parser = argparse.ArgumentParser(description="Record RelayOps phase-0 alert storm baseline")
    parser.add_argument("--mode", choices=("offline", "live"), default="offline")
    parser.add_argument("--scale", type=int, default=10)
    parser.add_argument("--seed", type=int, default=20260814)
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/reports/storm-phase0-baseline.json")
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--token", default="local-alert-webhook-secret")
    parser.add_argument("--namespace", default="phase0-baseline")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args()
    if args.scale < 1 or args.concurrency < 1 or args.timeout <= 0:
        parser.error("scale/concurrency must be >= 1 and timeout must be > 0")
    report = build_report(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"report": str(args.output), "dataset_sha256": report["dataset"]["sha256"], "current_semantics": report["current_semantics"]}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
