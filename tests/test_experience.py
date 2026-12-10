"""Experience-corpus regressions for the §5.2 sensitive-amount requirement.

The seam under test is the corpus interface itself: ``redact`` plus
``build_record``/``scan_for_leaks`` over a trajectory produced by the same
in-memory store the online flow uses.  T01 found raw amounts surviving the
corpus while emails and employee numbers were scrubbed; these cases pin the
amount half of the rule set and the fields that must stay untouched.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import unittest

from agent_ontology_rsi.experience import build_record, redact, scan_for_leaks
from agent_ontology_rsi.harness import RunHarness
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.store import build_store
from agent_ontology_rsi.telemetry import Observability

DEAD_ENDPOINT = "http://127.0.0.1:1/v1/traces"


class AmountRedactionTest(unittest.TestCase):
    def test_amount_with_unit_is_scrubbed(self) -> None:
        safe, hits = redact("华东区域 2026 年合同额为 2450.00 万元。")
        self.assertEqual(hits, ["amount"])
        self.assertNotIn("2450.00", safe)
        self.assertNotIn("万元", safe)
        self.assertIn("[已脱敏:金额]", safe)

    def test_amount_family_variants_are_scrubbed(self) -> None:
        safe, hits = redact("另有 1,200万元、2.5 亿元与 300 元三个口径。")
        self.assertEqual(hits, ["amount"])
        for needle in ("1,200", "2.5", "300"):
            self.assertNotIn(needle, safe)

    def test_years_counts_and_anchors_survive_redaction(self) -> None:
        text = (
            "2026 年覆盖 3 份合同，trace 7f3a9c2e5b8d4f1a0c6e9b2d5f8a3c71，"
            "发布包 sha256:1f2a6b1d0e5c4b7a9d3f8c2e5a7b4c1d0e9f8a7b6c5d4e3f2a1b0c9d8e7f6a5b"
        )
        safe, hits = redact(text)
        self.assertEqual(hits, [])
        self.assertEqual(safe, text)

    def test_scan_reports_unredacted_amount(self) -> None:
        leaks = scan_for_leaks(
            [{"trace_id": "leak-check", "answer": "合同额为 2450.00 万元。"}]
        )
        self.assertEqual(leaks, ["leak-check: amount"])


class CorpusRecordAmountTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.store = build_store(settings)
        cls.harness = RunHarness(
            settings=settings,
            store=cls.store,
            observability=Observability.install(
                enabled=False,
                endpoint=DEAD_ENDPOINT,
                service_name="ontology-rsi-test",
            ),
        )
        result = asyncio.run(cls.harness.collect("q_east_2026_signed"))
        assert result["terminal"] == "done"
        cls.trace_id = result["trace_id"]

    def test_corpus_hides_amounts_while_trace_keeps_them(self) -> None:
        row = next(r for r in self.store.recent_traces(5) if r["trace_id"] == self.trace_id)
        self.assertIn("2450.00 万元", row["answer"], "the stored trajectory stays untouched")

        record = build_record(row)
        self.assertNotIn("2450.00", json.dumps(record, ensure_ascii=False))
        self.assertNotIn("万元", record["answer"])
        self.assertIn("amount", record["redacted_kinds"])
        self.assertEqual(scan_for_leaks([record]), [])

        self.assertEqual(record["trace_id"], self.trace_id)
        self.assertEqual(record["release_bundle_id"], "R_demo")
        self.assertIn("2026 年", record["answer"])
        self.assertIn("3 份合同", record["answer"])


if __name__ == "__main__":
    unittest.main()
