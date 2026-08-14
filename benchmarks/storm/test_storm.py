"""阶段 0 生成器与基线的无基础设施测试。"""

from __future__ import annotations

import argparse
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.storm.baseline import build_report
from benchmarks.storm.generator import SCHEMA_VERSION, generate_storm, write_storm


class StormGeneratorTest(unittest.TestCase):
    def test_generation_is_deterministic(self) -> None:
        first = generate_storm(scale=2, seed=42)
        second = generate_storm(scale=2, seed=42)
        self.assertEqual(first.events, second.events)
        self.assertEqual(first.expectations, second.expectations)
        self.assertEqual(46, len(first.events))
        self.assertEqual(44, len({item["event_id"] for item in first.events}))

    def test_fixture_contains_all_required_scenarios(self) -> None:
        storm = generate_storm(scale=1, seed=7)
        scenarios = {item["scenario"] for item in storm.expectations}
        self.assertEqual({"exact_duplicate", "multi_instance", "dependency_cascade", "out_of_order", "delayed", "hot_tenant"}, scenarios)
        self.assertTrue(all(item["schema_version"] == SCHEMA_VERSION for item in storm.events))
        self.assertTrue(all(len(item["trace_id"]) == 32 for item in storm.events))
        hot = [item for item in storm.events if item["tenant_id"] == "tenant-hot"]
        self.assertEqual(8, len(hot))

    def test_written_manifest_hash_matches_jsonl(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            events, expected = write_storm(generate_storm(scale=1, seed=9), Path(directory))
            manifest = json.loads(expected.read_text(encoding="utf-8"))
            self.assertEqual("storm-fixture/v2", manifest["schema_version"])
            self.assertEqual(hashlib.sha256(events.read_bytes()).hexdigest(), manifest["events_sha256"])
            self.assertEqual(23, manifest["delivery_count"])
            self.assertEqual(22, manifest["unique_event_count"])
            self.assertEqual(11, len({item["expected_group_id"] for item in manifest["expectations"]}))
            self.assertEqual(7, len({item["expected_incident_id"] for item in manifest["expectations"] if item["expected_incident_id"]}))

    def test_offline_baseline_marks_unavailable_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            args = argparse.Namespace(
                mode="offline", scale=1, seed=11, output=output,
                base_url="http://localhost:8080", token="unused", namespace="test",
                concurrency=1, timeout=1.0,
            )
            report = build_report(args)
            self.assertEqual("storm-baseline/v2", report["schema_version"])
            self.assertEqual("not_instrumented", report["measurements"]["consumer_lag"]["status"])
            self.assertGreater(report["current_semantics"]["legacy_projected_incidents"], report["current_semantics"]["expected_alert_groups_after_phase2"])


if __name__ == "__main__":
    unittest.main()
