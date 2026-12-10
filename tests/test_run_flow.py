"""Run-flow contract: frame order, event coverage, isolation and grounding.

These exercise :meth:`RunHarness.stream` — the same interface the HTTP layer
uses — against the in-memory adapter of the runtime-data seam.
"""

from __future__ import annotations

import asyncio
import dataclasses
import unittest

from agent_ontology_rsi.contracts import event_names, missing_core_fields
from agent_ontology_rsi.harness import CALIBER_CHECK_ID, RunHarness, UnknownQuestion
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.store import build_store
from agent_ontology_rsi.telemetry import Observability


def make_harness() -> RunHarness:
    settings = dataclasses.replace(
        Settings.from_env(),
        store_backend="memory",
        observability_enabled=False,
        frame_pacing_ms=0,
    )
    store = build_store(settings)
    observability = Observability.install(
        enabled=False,
        endpoint=settings.otel_endpoint,
        service_name=settings.service_name,
    )
    return RunHarness(settings=settings, store=store, observability=observability)


def _semantic_events(result: dict) -> list[dict]:
    return [frame["data"] for frame in result["frames"] if frame["name"] == "semantic_event"]


def _payloads(events: list[dict], name: str) -> list[dict]:
    return [event["payload"] for event in events if event["name"] == name]


class StreamContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.harness = make_harness()

    def _frames(self, question_id: str) -> dict:
        return _run(self.harness.collect(question_id))

    def test_started_first_and_single_terminal_frame(self) -> None:
        result = self._frames("q_east_2026_signed")
        names = [frame["name"] for frame in result["frames"]]
        self.assertEqual(names[0], "started")
        self.assertEqual(names[-1], "done")
        self.assertEqual(
            [name for name in names if name in {"done", "run_error"}],
            ["done"],
            "exactly one terminal frame is allowed",
        )
        envelope = result["frames"][0]["data"]["envelope"]
        self.assertEqual(envelope["trace_id"], result["trace_id"])
        for key in ("enterprise.release_bundle_id", "enterprise.data_snapshot", "enterprise.user_scope_hash"):
            self.assertIn(key, envelope)

    def test_text_and_semantic_frames_interleave(self) -> None:
        names = [frame["name"] for frame in self._frames("q_east_2026_signed")["frames"]]
        first_semantic = names.index("semantic_event")
        last_text = max(index for index, name in enumerate(names) if name == "text_delta")
        self.assertGreater(first_semantic, 0)
        self.assertLess(first_semantic, last_text)

    def test_answer_is_grounded_in_tool_results(self) -> None:
        result = self._frames("q_east_2026_signed")
        text = "".join(
            frame["data"]["text"] for frame in result["frames"] if frame["name"] == "text_delta"
        )
        self.assertIn("2450", text)
        self.assertNotIn("{", text, "placeholders must all be resolved from tool results")
        self.assertEqual(result["trace_id"], result["frames"][-1]["data"]["trace_id"])
        document = self.harness.store.trace(result["trace_id"])
        self.assertIsNotNone(document)
        self.assertIn("2450", document["answer"], "the trace interface returns the whole run")
        self.assertEqual(document["status"], "succeeded")
        self.assertEqual(document["question_id"], "q_east_2026_signed")

    def test_all_eight_semantic_events_are_reachable(self) -> None:
        result = self._frames("q_full_event_coverage")
        emitted = {
            frame["data"]["name"]
            for frame in result["frames"]
            if frame["name"] == "semantic_event"
        }
        self.assertEqual(set(event_names()) - emitted, set())
        violations = [
            frame["data"]["payload"]
            for frame in result["frames"]
            if frame["name"] == "semantic_event"
            and frame["data"]["name"] == "evaluation.rule_violation"
        ]
        self.assertTrue(violations)
        self.assertEqual(violations[0]["constraint_id"], "rule:demo_signed_contracts")
        self.assertEqual(result["terminal"], "done")

    def test_missing_anchor_is_quarantined_not_stored(self) -> None:
        result = self._frames("q_missing_anchor")
        self.assertEqual(result["terminal"], "run_error")
        self.assertIsNone(self.harness.store.trace(result["trace_id"]))
        quarantined = self.harness.store.quarantined()
        self.assertEqual(quarantined[0].trace_id, result["trace_id"])
        self.assertIn("enterprise.data_snapshot", quarantined[0].reason)
        self.assertTrue(self.harness.store.stats()["quarantined"])

    def test_scripted_failure_reports_run_error(self) -> None:
        result = self._frames("q_run_failure")
        self.assertEqual(result["terminal"], "run_error")
        self.assertNotIn("done", [frame["name"] for frame in result["frames"]])
        self.assertIn("超时", result["frames"][-1]["data"]["message"])
        stored = [
            row for row in self.harness.store.recent_traces(20)
            if row["trace_id"] == result["trace_id"]
        ]
        self.assertEqual(stored[0]["status"], "failed")

    def test_plan_events_describe_the_real_dag(self) -> None:
        events = _semantic_events(self._frames("q_compare_2026_regions"))
        created = _payloads(events, "agent.plan_created")[0]
        revised = _payloads(events, "agent.plan_revised")[0]
        self.assertEqual(created["plan_id"], revised["plan_id"])
        self.assertEqual((created["revision"], revised["revision"]), (1, 2))
        self.assertGreaterEqual(created["task_count"], 1)
        self.assertEqual(
            created["parallel_groups"],
            [["resolve-caliber"], ["fetch-east", "fetch-north"]],
            "nodes without mutual dependencies share one parallel wave",
        )
        self.assertEqual(
            created["plan_dag"]["edges"],
            [
                {"from": "resolve-caliber", "to": "fetch-east"},
                {"from": "resolve-caliber", "to": "fetch-north"},
            ],
        )
        self.assertEqual(
            [node["id"] for node in created["plan_dag"]["nodes"]],
            ["resolve-caliber", "fetch-east", "fetch-north"],
        )
        self.assertEqual(created["task_count"], 3)
        self.assertEqual(revised["task_count"], 4, "a real revision adds a node")
        self.assertIn("fetch-south", [node["id"] for node in revised["plan_dag"]["nodes"]])
        self.assertEqual(
            revised["parallel_groups"],
            [["resolve-caliber"], ["fetch-east", "fetch-north", "fetch-south"]],
        )
        self.assertTrue(revised["revision_reason"])
        self.assertEqual(revised["revision_reason"], revised["reason"])

    def test_team_and_retry_events_report_real_observations(self) -> None:
        events = _semantic_events(self._frames("q_full_event_coverage"))
        spawned = _payloads(events, "agent.team_spawned")
        self.assertEqual(len(spawned), 2, "the script spawns two review members")
        self.assertEqual(spawned[0]["spawned_roles"], ["财务口径复核"])
        self.assertEqual(spawned[1]["spawned_roles"], ["财务口径复核", "数据质量抽样"])
        self.assertEqual(spawned[1]["member_count"], 2)
        self.assertEqual(spawned[0]["team_id"], spawned[1]["team_id"])
        self.assertEqual(
            spawned[1]["domains_covered"],
            sorted({"口径治理", "合同经营", "数据质量"}),
        )
        self.assertEqual(spawned[0]["policy_rule_id"], "rule:demo_signed_contracts")

        retries = _payloads(events, "agent.tool_retry")
        self.assertEqual(
            [retry["error_type"] for retry in retries],
            ["ontology_index_stale", "upstream_timeout"],
        )
        self.assertEqual(
            retries[0]["param_diff"],
            {"query": {"from": "华东签约额", "to": "合同额"}},
            "the retry that changed an argument reports the change",
        )
        self.assertEqual(
            retries[1]["param_diff"],
            {},
            "a retry with identical arguments really changes nothing",
        )
        self.assertEqual([retry["attempt_num"] for retry in retries], [1, 1])
        self.assertEqual(
            [retry["tool_name"] for retry in retries],
            ["browse_terms", "query_contract_metric"],
        )

        violations = _payloads(events, "evaluation.rule_violation")
        self.assertTrue(violations)
        self.assertEqual(violations[0]["check_id"], CALIBER_CHECK_ID)
        self.assertTrue(violations[0]["auto_repaired"])
        self.assertEqual(
            violations[0]["repaired_amount_wan"],
            self.harness.store.contract_metric("华东", 2026, "signed")["amount_wan"],
            "the guard re-aggregates under the mandatory caliber",
        )

    def test_stream_and_trajectory_carry_the_same_core_fields(self) -> None:
        result = self._frames("q_full_event_coverage")
        streamed = _semantic_events(result)
        stored = self.harness.store.trace(result["trace_id"])["events"]
        self.assertEqual(streamed, stored, "one payload feeds both projections")
        for label, events in (("stream", streamed), ("trajectory", stored)):
            for event in events:
                self.assertEqual(
                    missing_core_fields(event["name"], event["payload"]),
                    [],
                    f"{label} event {event['name']} lacks §5.1 core fields",
                )

    def test_unknown_question_raises_before_streaming(self) -> None:
        with self.assertRaises(UnknownQuestion):
            _run(self.harness.collect("q_does_not_exist"))


class PostgresTrajectoryTest(unittest.TestCase):
    """Runs only when the API container has a reachable database."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = Settings.from_env()
        cls.store = build_store(cls.settings)
        cls.harness = RunHarness(
            settings=cls.settings,
            store=cls.store,
            observability=Observability.install(
                enabled=False,
                endpoint=cls.settings.otel_endpoint,
                service_name=cls.settings.service_name,
            ),
        )

    def test_partitions_and_trace_lookup(self) -> None:
        if self.settings.store_backend == "memory":
            self.skipTest("postgres backend not configured")
        result = _run(self.harness.collect("q_east_2026_signed"))
        self.assertEqual(result["terminal"], "done")
        document = self.store.trace(result["trace_id"])
        self.assertIsNotNone(document)
        self.assertEqual(document["envelope"]["trace_id"], result["trace_id"])
        self.assertTrue(document["events"])
        partitions = self.store.stats()["trajectory_partitions"]
        self.assertGreaterEqual(partitions, 1)

    def test_both_adapters_return_the_same_browse_results(self) -> None:
        if self.settings.store_backend == "memory":
            self.skipTest("postgres backend not configured")
        memory = build_store(dataclasses.replace(self.settings, store_backend="memory"))
        for query in ("签约额", "合同额", "区域"):
            self.assertEqual(self.store.browse_terms(query), memory.browse_terms(query))

    def test_coverage_events_reach_the_stored_trajectory(self) -> None:
        if self.settings.store_backend == "memory":
            self.skipTest("postgres backend not configured")
        result = _run(self.harness.collect("q_full_event_coverage"))
        self.assertEqual(result["terminal"], "done")
        stored = self.store.trace(result["trace_id"])["events"]
        emitted = {event["name"] for event in stored}
        self.assertEqual(set(event_names()) - emitted, set())
        self.assertEqual(
            [event["name"] for event in stored],
            [
                "agent.plan_created",
                "agent.team_spawned",
                "agent.team_spawned",
                "agent.tool_retry",
                "ontology.browse",
                "ontology.resolve",
                "agent.tool_retry",
                "ontology.rule_applied",
                "evaluation.rule_violation",
                "agent.plan_revised",
                "ontology.rule_applied",
            ],
            "sequential tool execution keeps the scripted event order",
        )
        self.assertEqual(
            [event["payload"]["applied"] for event in stored if event["name"] == "ontology.rule_applied"],
            [False, True],
        )


def _run(coroutine):
    return asyncio.run(coroutine)


if __name__ == "__main__":
    unittest.main()
