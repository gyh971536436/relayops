"""生成确定性的 AlertEnvelopeV1 告警风暴数据。

生成器刻意不依赖业务实现。事件文件是后续新旧关联策略共同使用的输入，
expectations 文件保存场景语义，避免在优化期间偷偷修改标准答案。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "alert-envelope/v1"
DEFAULT_START = datetime(2026, 1, 15, 8, 0, tzinfo=timezone.utc)


@dataclass(frozen=True)
class GeneratedStorm:
    events: list[dict[str, Any]]
    expectations: list[dict[str, Any]]
    seed: int
    scale: int


def _stable_hex(seed: int, value: str, length: int) -> str:
    """由 seed 与逻辑 ID 生成稳定十六进制片段，保证风暴事件可复现。"""
    return hashlib.sha256(f"{seed}:{value}".encode()).hexdigest()[:length]


def _iso(value: datetime) -> str:
    """把时间格式化为 AlertEnvelopeV1 使用的 UTC RFC3339。"""
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _event(
    *,
    seed: int,
    logical_id: str,
    tenant: str,
    service: str,
    alert_class: str,
    status: str,
    starts_at: datetime,
    received_at: datetime,
    instance: str,
    severity: str = "SEV2",
    region: str = "ap-southeast-1",
    legacy_fingerprint: str | None = None,
) -> dict[str, Any]:
    """构造一条确定性 AlertEnvelopeV1 投递，作为关联基准的输入事件。"""
    source_event_id = f"demo-{_stable_hex(seed, logical_id, 24)}"
    fingerprint = legacy_fingerprint or f"{service}:{alert_class}:{instance}"
    event_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"relayops:{seed}:{logical_id}"))
    return {
        "event_id": event_id,
        "idempotency_key": hashlib.sha256(f"demo-alertmanager:{source_event_id}".encode()).hexdigest(),
        "tenant_id": tenant,
        "source": "demo-alertmanager",
        "source_event_id": source_event_id,
        "service": service,
        "environment": "staging",
        "region": region,
        "alert_class": alert_class,
        "severity": severity,
        "status": status,
        "starts_at": _iso(starts_at),
        "ends_at": _iso(received_at) if status == "RESOLVED" else None,
        "received_at": _iso(received_at),
        "labels": {"instance": instance, "team": f"{service}-team", "cluster": logical_id.split(":", 1)[0]},
        "annotations": {
            "summary": f"{service} {alert_class} {status.lower()}",
            "fixture_batch": logical_id.split(":", 1)[0],
        },
        "schema_version": SCHEMA_VERSION,
        "trace_id": _stable_hex(seed, f"trace:{logical_id}", 32),
        "legacy_fingerprint": fingerprint,
    }


def generate_storm(scale: int = 10, seed: int = 20260814) -> GeneratedStorm:
    """生成确定性告警风暴及其 expected 语义。

    scale 只复制独立故障批次，不改变单批次场景比例；事件供新旧关联策略共用，避免优化时改写标准答案。
    """
    if scale < 1:
        raise ValueError("scale must be >= 1")
    events: list[dict[str, Any]] = []
    expectations: list[dict[str, Any]] = []

    def append(event: dict[str, Any], scenario: str, incident_key: str | None, relation: str = "primary") -> None:
        """把事件与期望分组/Incident 语义成对写入，冻结场景标准答案。"""
        generation = str(event["annotations"]["fixture_batch"])
        group_key = ":".join((event["tenant_id"], event["environment"], event["service"], event["alert_class"]))
        events.append(event)
        expectations.append({
            "delivery_index": len(events) - 1,
            "event_id": event["event_id"],
            "scenario": scenario,
            "expected_group_key": group_key,
            "expected_group_id": f"{group_key}:{generation}",
            "expected_incident_key": incident_key,
            "expected_incident_id": f"{incident_key}:{generation}" if incident_key else None,
            "expected_relation": relation,
        })

    for batch in range(scale):
        base = DEFAULT_START + timedelta(minutes=batch * 10)
        tenant = f"tenant-{batch % 3 + 1}"
        prefix = f"batch-{batch}"

        duplicate = _event(
            seed=seed, logical_id=f"{prefix}:duplicate", tenant=tenant,
            service="order", alert_class="high-error-rate", status="FIRING",
            starts_at=base, received_at=base + timedelta(seconds=1), instance="order-0",
            severity="SEV1", legacy_fingerprint=f"{prefix}:order:5xx",
        )
        append(duplicate, "exact_duplicate", f"{tenant}:staging:order:high-error-rate")
        append(dict(duplicate), "exact_duplicate", f"{tenant}:staging:order:high-error-rate")

        for instance_no in range(4):
            append(_event(
                seed=seed, logical_id=f"{prefix}:multi:{instance_no}", tenant=tenant,
                service="payment", alert_class="latency-high", status="FIRING",
                starts_at=base, received_at=base + timedelta(seconds=2 + instance_no),
                instance=f"payment-{instance_no}", legacy_fingerprint=f"{prefix}:payment:{instance_no}:latency",
            ), "multi_instance", f"{tenant}:staging:payment:latency-high")

        cascade = (
            ("postgres", "connection-pool-exhausted", "root"),
            ("payment", "dependency-timeout", "symptom"),
            ("order", "dependency-timeout", "symptom"),
            ("gateway", "high-5xx", "symptom"),
        )
        for order, (service, alert_class, relation) in enumerate(cascade):
            append(_event(
                seed=seed, logical_id=f"{prefix}:cascade:{service}", tenant=tenant,
                service=service, alert_class=alert_class, status="FIRING",
                starts_at=base + timedelta(seconds=10),
                received_at=base + timedelta(seconds=11 + order), instance=f"{service}-0",
                severity="SEV1", legacy_fingerprint=f"{prefix}:{service}:{alert_class}",
            ), "dependency_cascade", f"{tenant}:staging:postgres:connection-pool-exhausted", relation)

        shared_fingerprint = f"{prefix}:inventory:queue-lag"
        resolved = _event(
            seed=seed, logical_id=f"{prefix}:out-of-order:resolved", tenant=tenant,
            service="inventory", alert_class="queue-lag", status="RESOLVED",
            starts_at=base + timedelta(seconds=20), received_at=base + timedelta(seconds=22),
            instance="inventory-0", legacy_fingerprint=shared_fingerprint,
        )
        firing = _event(
            seed=seed, logical_id=f"{prefix}:out-of-order:firing", tenant=tenant,
            service="inventory", alert_class="queue-lag", status="FIRING",
            starts_at=base + timedelta(seconds=20), received_at=base + timedelta(seconds=23),
            instance="inventory-0", legacy_fingerprint=shared_fingerprint,
        )
        append(resolved, "out_of_order", None)
        append(firing, "out_of_order", None)

        append(_event(
            seed=seed, logical_id=f"{prefix}:delayed", tenant=tenant,
            service="catalog", alert_class="cpu-high", status="FIRING",
            starts_at=base - timedelta(minutes=5), received_at=base + timedelta(seconds=30),
            instance="catalog-0", legacy_fingerprint=f"{prefix}:catalog:cpu",
        ), "delayed", f"{tenant}:staging:catalog:cpu-high")

        for index in range(10):
            mixed_tenant = "tenant-hot" if index < 8 else f"tenant-cold-{index - 7}"
            append(_event(
                seed=seed, logical_id=f"{prefix}:tenant-mix:{index}", tenant=mixed_tenant,
                service="search", alert_class="request-timeout", status="FIRING",
                starts_at=base + timedelta(seconds=40), received_at=base + timedelta(seconds=40 + index),
                instance=f"search-{index}", legacy_fingerprint=f"{prefix}:{mixed_tenant}:search:{index}",
            ), "hot_tenant", f"{mixed_tenant}:staging:search:request-timeout")

    return GeneratedStorm(events=events, expectations=expectations, seed=seed, scale=scale)


def write_storm(storm: GeneratedStorm, output_dir: Path) -> tuple[Path, Path]:
    """把风暴事件与 expectations 清单写入固定路径，供 baseline 与评测共用。"""
    output_dir.mkdir(parents=True, exist_ok=True)
    events_path = output_dir / "alert-storm-v1.jsonl"
    expectations_path = output_dir / "alert-storm-v1.expected.json"
    event_text = "".join(json.dumps(item, ensure_ascii=False, sort_keys=True) + "\n" for item in storm.events)
    events_path.write_text(event_text, encoding="utf-8")
    manifest = {
        "schema_version": "storm-fixture/v2",
        "seed": storm.seed,
        "scale": storm.scale,
        "delivery_count": len(storm.events),
        "unique_event_count": len({item["event_id"] for item in storm.events}),
        "events_sha256": hashlib.sha256(event_text.encode()).hexdigest(),
        "expectations": storm.expectations,
    }
    expectations_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return events_path, expectations_path


def main() -> int:
    """命令行入口：按 scale/seed 生成告警风暴 Fixture。"""
    parser = argparse.ArgumentParser(description="Generate deterministic RelayOps alert-storm fixtures")
    parser.add_argument("--scale", type=int, default=10)
    parser.add_argument("--seed", type=int, default=20260814)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).resolve().parent / "fixtures")
    args = parser.parse_args()
    storm = generate_storm(scale=args.scale, seed=args.seed)
    events, expected = write_storm(storm, args.output_dir)
    print(json.dumps({"events": str(events), "expectations": str(expected), "deliveries": len(storm.events)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
