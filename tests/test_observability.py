"""Observability and offline funnel: soft-fail export, spool, replay, desensitization."""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agent_ontology_rsi.experience import (
    REDACTION_VERSION,
    append_experience,
    build_record,
    corpus_path,
    read_experience,
    redact,
    scan_for_leaks,
)
from agent_ontology_rsi.contracts import SemanticEventName
from agent_ontology_rsi.harness import RunHarness
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.store import build_store
from agent_ontology_rsi.tools import RunCollector
from agent_ontology_rsi.telemetry import (
    Observability,
    SpoolingExporter,
    _trace_id_hex,
    new_trace_id,
    otlp_payload,
    replay_observations,
)

DEAD_ENDPOINT = "http://127.0.0.1:1/v1/traces"


class _ForwardProcessor(SpanProcessor):
    """Keep ended spans in memory so the exporter under test gets real objects."""

    def __init__(self, collector: InMemorySpanExporter) -> None:
        self._collector = collector

    def on_start(self, span, parent_context=None) -> None:
        return None

    def on_end(self, span) -> None:
        self._collector.export([span])

    def shutdown(self) -> None:
        return None

    def force_flush(self, timeout_millis: int = 3000) -> bool:
        return True


def _finished_spans():
    collector = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(_ForwardProcessor(collector))
    tracer = provider.get_tracer("test")
    with tracer.start_as_current_span("enterprise.agent.run") as root:
        root.set_attribute("enterprise.data_snapshot", "D_demo")
        with tracer.start_as_current_span("gen_ai.chat"):
            pass
    provider.shutdown()
    return collector.get_finished_spans()


class OTLPProjectionTest(unittest.TestCase):
    def test_generated_trace_ids_look_like_otel_ids(self) -> None:
        identifiers = {new_trace_id() for _ in range(20)}
        self.assertEqual(len(identifiers), 20)
        for identifier in identifiers:
            self.assertRegex(identifier, r"^[0-9a-f]{32}$")

    def test_tempo_trace_ids_are_normalized(self) -> None:
        trace_id = new_trace_id()
        encoded = base64.b64encode(bytes.fromhex(trace_id)).decode("ascii")
        self.assertEqual(_trace_id_hex(encoded), trace_id)
        self.assertEqual(_trace_id_hex(trace_id.upper()), trace_id)
        self.assertEqual(_trace_id_hex("not-a-trace-id"), "not-a-trace-id")

    def test_payload_carries_ids_parents_and_anchors(self) -> None:
        spans = _finished_spans()
        self.assertEqual(len(spans), 2)
        payload = otlp_payload(spans)
        scope_spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
        by_name = {span["name"]: span for span in scope_spans}
        root, child = by_name["enterprise.agent.run"], by_name["gen_ai.chat"]
        self.assertEqual(root["traceId"], f"{spans[0].get_span_context().trace_id:032x}")
        self.assertEqual(child["traceId"], root["traceId"])
        self.assertEqual(child["parentSpanId"], root["spanId"])
        self.assertNotIn("parentSpanId", root)
        self.assertEqual(root["kind"], 1)
        attributes = {item["key"]: item["value"] for item in root["attributes"]}
        self.assertEqual(attributes["enterprise.data_snapshot"], {"stringValue": "D_demo"})
        resource = {
            item["key"]: item["value"] for item in payload["resourceSpans"][0]["resource"]["attributes"]
        }
        self.assertIn("telemetry.sdk.language", resource)

    def test_export_failure_spools_and_soft_fails(self) -> None:
        spans = _finished_spans()
        spooled: list[tuple[str | None, dict, str]] = []
        exporter = SpoolingExporter(DEAD_ENDPOINT, lambda *args: spooled.append(args))
        self.assertEqual(exporter.export(spans), SpanExportResult.SUCCESS)
        self.assertEqual(exporter.export([]), SpanExportResult.SUCCESS)
        self.assertEqual(len(spooled), 1)
        trace_id, payload, error = spooled[0]
        self.assertEqual(trace_id, f"{spans[0].get_span_context().trace_id:032x}")
        self.assertIn("resourceSpans", payload)
        self.assertTrue(error)
        self.assertEqual(exporter.spooled, 1)
        self.assertEqual(exporter.exported, 0)


class CompensationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        self.store = build_store(self.settings)

    def test_pending_rows_retry_then_resolve(self) -> None:
        self.store.spool_observation(new_trace_id(), otlp_payload([]), "collector unreachable")
        pending = self.store.pending_observations()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].attempts, 1)

        with mock.patch(
            "agent_ontology_rsi.telemetry.post_otlp",
            side_effect=RuntimeError("still down"),
        ):
            first = replay_observations(self.store, DEAD_ENDPOINT)
        self.assertEqual(first, {"replayed": 0, "failed": 1, "remaining": 1})
        retried = self.store.pending_observations()[0]
        self.assertEqual(retried.attempts, 2)
        self.assertIn("still down", retried.last_error or "")

        endpoint = "http://otel-collector:4318/v1/traces"
        with mock.patch("agent_ontology_rsi.telemetry.post_otlp") as posted:
            second = replay_observations(self.store, endpoint)
        self.assertEqual(second, {"replayed": 1, "failed": 0, "remaining": 0})
        posted.assert_called_once_with(endpoint, otlp_payload([]))
        stats = self.store.stats()
        self.assertEqual((stats["spool_pending"], stats["spool_flushed"]), (0, 1))


class ObservabilityInstallTest(unittest.TestCase):
    def test_disabled_records_no_span_event(self) -> None:
        observability = Observability.install(
            enabled=False,
            endpoint=DEAD_ENDPOINT,
            service_name="ontology-rsi-test",
        )
        with observability.run_span(new_trace_id(), {"trace_id": "x"}):
            collector = RunCollector()
            collector.record(SemanticEventName.PLAN_CREATED, {"plan_id": "p"})
        self.assertEqual([name for name, _ in collector.events], ["agent.plan_created"])

    def test_semantic_events_reach_the_serialized_span(self) -> None:
        """One recorded payload must survive into the OTLP batch on the wire."""
        spooled: list[tuple[str | None, dict, str]] = []
        observability = Observability.install(
            enabled=True,
            endpoint=DEAD_ENDPOINT,
            service_name="ontology-rsi-test",
            spool=lambda *args: spooled.append(args),
        )
        try:
            with observability.run_span(new_trace_id(), {"enterprise.data_snapshot": "D_demo"}):
                collector = RunCollector()
                collector.record(
                    SemanticEventName.PLAN_CREATED,
                    {
                        "plan_id": "p1",
                        "plan_dag": {"nodes": [{"id": "n1"}], "edges": []},
                        "parallel_groups": [["n1"]],
                        "task_count": 1,
                        "revision": 1,
                    },
                )
                collector.record(SemanticEventName.TOOL_RETRY, {"tool_name": "browse_terms"})
            self.assertTrue(observability.flush())
        finally:
            observability.shutdown()

        spans = [
            span
            for _, payload, _ in spooled
            for group in payload["resourceSpans"]
            for scope in group["scopeSpans"]
            for span in scope["spans"]
            if span["name"] == "enterprise.agent.run"
        ]
        self.assertTrue(spans, "the run span must be exported")
        events = {event["name"]: event for event in spans[0].get("events", [])}
        self.assertEqual(
            set(events) - {"agent.plan_created", "agent.tool_retry"},
            set(),
        )
        self.assertTrue(events, "recorded semantic events must reach the span")
        attributes = {
            item["key"]: item["value"] for item in events["agent.plan_created"]["attributes"]
        }
        self.assertEqual(attributes["plan_id"], {"stringValue": "p1"})
        self.assertEqual(
            json.loads(attributes["plan_dag"]["stringValue"]),
            {"nodes": [{"id": "n1"}], "edges": []},
            "containers travel as canonical JSON text",
        )
        self.assertEqual(json.loads(attributes["parallel_groups"]["stringValue"]), [["n1"]])

    def test_disabled_installation_creates_no_span(self) -> None:
        observability = Observability.install(
            enabled=False,
            endpoint=DEAD_ENDPOINT,
            service_name="ontology-rsi-test",
        )
        with observability.run_span(new_trace_id(), {"trace_id": "x"}) as span:
            self.assertIsNone(span)
        self.assertEqual(observability.counters(), {"exported_batches": 0, "spooled_batches": 0})
        self.assertFalse(observability.flush())

    def test_enabled_run_span_keeps_the_trace_id_and_anchors(self) -> None:
        trace_id = new_trace_id()
        spooled: list[tuple[str | None, dict, str]] = []
        observability = Observability.install(
            enabled=True,
            endpoint=DEAD_ENDPOINT,
            service_name="ontology-rsi-test",
            spool=lambda *args: spooled.append(args),
        )
        try:
            with observability.run_span(trace_id, {"enterprise.data_snapshot": "D_demo"}):
                current = otel_trace.get_current_span().get_span_context()
                self.assertEqual(f"{current.trace_id:032x}", trace_id)
                child = otel_trace.get_tracer("test").start_span("gen_ai.chat")
                self.assertEqual(f"{child.get_span_context().trace_id:032x}", trace_id)
                child.end()
            self.assertTrue(observability.flush())
        finally:
            observability.shutdown()

        self.assertGreaterEqual(observability.counters()["spooled_batches"], 1)
        self.assertEqual({item[0] for item in spooled}, {trace_id})
        spans = [
            span
            for _, payload, _ in spooled
            for group in payload["resourceSpans"]
            for scope in group["scopeSpans"]
            for span in scope["spans"]
        ]
        names = {span["name"] for span in spans}
        self.assertIn("enterprise.agent.run", names)
        for span in spans:
            keys = {item["key"] for item in span["attributes"]}
            self.assertIn("enterprise.data_snapshot", keys, f"{span['name']} lost its anchors")


class DesensitizationTest(unittest.TestCase):
    def test_redact_scrubs_every_rule(self) -> None:
        text = "联系 zhangsan@example.com，工号 EMP0001，手机 13800138000，证件 110101199003077758，负责人张三"
        safe, hits = redact(text)
        for needle in (
            "zhangsan@example.com",
            "EMP0001",
            "13800138000",
            "110101199003077758",
            "张三",
        ):
            self.assertNotIn(needle, safe)
        self.assertEqual(hits, ["email", "employee_no", "phone", "id_card", "person_name"])
        self.assertEqual(redact("华东区域 2026 已签约合同额")[1], [])

    def test_corpus_records_are_allowlisted_and_clean(self) -> None:
        settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        store = build_store(settings)
        harness = RunHarness(
            settings=settings,
            store=store,
            observability=Observability.install(
                enabled=False,
                endpoint=DEAD_ENDPOINT,
                service_name="ontology-rsi-test",
            ),
        )
        result = asyncio.run(harness.collect("q_east_2026_signed"))
        self.assertEqual(result["terminal"], "done")
        row = next(r for r in store.recent_traces(5) if r["trace_id"] == result["trace_id"])
        self.assertIn("zhangsan@example.com", row["prompt"])

        with tempfile.TemporaryDirectory() as tmp:
            experience_dir = Path(tmp)
            counts = append_experience(store, experience_dir, limit=10)
            self.assertEqual(counts["appended"], 1)
            self.assertEqual(counts["with_redaction"], 1)
            self.assertEqual(counts["skipped"], 0)
            self.assertEqual(corpus_path(experience_dir), Path(tmp) / "corpus.jsonl")

            records = read_experience(experience_dir, limit=10)
            self.assertEqual(scan_for_leaks(records), [])
            record = records[0]
            self.assertNotIn("@", json.dumps(record, ensure_ascii=False))
            self.assertEqual(record["trace_id"], result["trace_id"])
            self.assertEqual(record["redaction_version"], REDACTION_VERSION)
            self.assertIn("email", record["redacted_kinds"])
            self.assertIn("employee_no", record["redacted_kinds"])
            self.assertNotIn("envelope", record, "only allowlisted fields survive")
            self.assertEqual(record["release_bundle_id"], "R_demo")
            self.assertTrue(record["event_names"])
            allowed = set(build_record(row))
            self.assertEqual(set(record) - allowed, set())
            lines = corpus_path(experience_dir).read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), counts["appended"])


if __name__ == "__main__":
    unittest.main()
