"""治理面离线孪生自检：状态机、DSL 模式、授权矩阵、守卫语义、探针契约、评估数学与种子完整性。

不依赖 PostgreSQL——真库侧同一批断言由 ``ontology-rsi governance-verify`` 负责；
本文件守的是"规则只写一份"的那份规则本身。
"""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from agent_ontology_rsi.governance import patch as patch_mod
from agent_ontology_rsi.governance import probe as probe_mod
from agent_ontology_rsi.governance.contracts import (
    LEGAL_TRANSITIONS,
    PIPELINE_STAGES,
    PATCH_OPS,
    TERMINAL_STATES,
    DecisionForbidden,
    GovernanceGrant,
    IllegalTransition,
    InvalidPatch,
    IssueRecord,
    RevisionConflict,
    allowed_actions,
    may_decide,
    may_read,
    may_transition,
    parse_patch,
)
from agent_ontology_rsi.governance.evaluation import l2_facts_report, verify_predictions
from agent_ontology_rsi.governance.grants import GOVERNANCE_GRANTS
from agent_ontology_rsi.governance.impact import analyze_impact
from agent_ontology_rsi.governance.ledger import InMemoryGovernanceLedger
from agent_ontology_rsi.identity import (
    AUTHORITATIVE_OWNER,
    GOVERNANCE_APPROVER,
    OPERATOR,
    SECURITY_REVIEWER,
    TENANT_B_OPERATOR,
)

NOW = datetime(2026, 12, 11, tzinfo=timezone.utc)
SEED_FILE = Path(__file__).resolve().parents[1] / "docker" / "seed" / "governance-v1.json"


def issue(state: str, **overrides) -> IssueRecord:
    fields = {
        "id": "iss:test",
        "tenant_id": "T_ACME",
        "domain": "operation_360",
        "title": "t",
        "reason": "r",
        "source": "manual",
        "state": state,
        "tier": "L2",
        "revision": 0,
        "updated_at": NOW,
        "created_at": NOW,
    }
    return IssueRecord(**{**fields, **overrides})


def term(term_id: str, *, track: str = "authoritative", kind: str = "business_metric", **extra) -> dict:
    row = {
        "tenant_id": "T_ACME",
        "ontology_ver": "O_demo_cX",
        "term_id": term_id,
        "business_domain": "operation_360",
        "name": term_id.split(":")[-1],
        "aliases": [],
        "entity_kind": kind,
        "description": "",
        "track": track,
        "governance_tier": "L2_CONTROLLED" if track == "authoritative" else "L1_ADAPTIVE",
        "owner_role": "",
        "acl_tags": [],
        "embedding": [0.01] * 384,
        "properties": {},
        "valid_from": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "valid_to": None,
        "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "expired_at": None,
    }
    return {**row, **extra}


def fresh_graph(**rows) -> patch_mod.CandidateGraph:
    graph = patch_mod.CandidateGraph(
        tenant_id="T_ACME", base_version="O_demo", candidate_ver="O_demo_cX"
    )
    graph.terms = rows.get("terms", [term("term:metric:a"), term("term:metric:b", track="adaptive")])
    graph.relations = rows.get("relations", [])
    graph.mappings = rows.get("mappings", [
        {
            "tenant_id": "T_ACME", "ontology_ver": "O_demo_cX", "mapping_id": "map:a",
            "term_id": "term:metric:a", "business_domain": "operation_360", "source_type": "table",
            "physical_ref": "probe_sources://ps_a", "aggregation_expr": "sum(x)", "join_paths": [],
            "grain": "daily", "priority": 100, "title": "", "description": "",
            "track": "authoritative", "evidence_ids": [], "acl_tags": [], "schema_profile": {},
            "valid_from": datetime(2026, 1, 1, tzinfo=timezone.utc), "valid_to": None,
            "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc), "expired_at": None,
        }
    ])
    graph.constraints = rows.get("constraints", [
        {
            "tenant_id": "T_ACME", "ontology_ver": "O_demo_cX", "constraint_id": "rule:a",
            "target_ids": ["term:metric:a"], "business_domain": "operation_360",
            "natural_language_rule": "口径说明", "executable_predicate": "", "constraint_type": "metric_caliber",
            "severity": "HARD_INVARIANT", "priority": 100, "title": "", "description": "",
            "track": "authoritative", "evidence_ids": [], "acl_tags": [],
            "valid_from": datetime(2026, 1, 1, tzinfo=timezone.utc), "valid_to": None,
            "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc), "expired_at": None,
        }
    ])
    graph.evidences = rows.get("evidences", [])
    return graph


def apply(ops, *, graph=None, tier="L2"):
    return patch_mod.apply_patch(graph or fresh_graph(), parse_patch(ops), source_tier=tier, now=NOW)


class StateMachineTests(unittest.TestCase):
    def test_pipeline_chain_is_legal(self) -> None:
        for current, nxt in zip(PIPELINE_STAGES, PIPELINE_STAGES[1:]):
            self.assertTrue(may_transition(current, nxt), f"{current}->{nxt}")

    def test_gate_forks_and_decision_edges(self) -> None:
        self.assertTrue(may_transition("GATED", "PENDING_APPROVAL"))
        self.assertTrue(may_transition("GATED", "PUBLISHED"))
        self.assertTrue(may_transition("PENDING_APPROVAL", "PUBLISHED"))
        self.assertTrue(may_transition("PENDING_APPROVAL", "REJECTED"))
        self.assertTrue(may_transition("PUBLISHED", "ROLLED_BACK"))

    def test_illegal_jumps_and_terminal_states(self) -> None:
        self.assertFalse(may_transition("DETECTED", "GATED"))
        self.assertFalse(may_transition("PATCH_PROPOSED", "IMPACT_ANALYZED"))
        self.assertFalse(may_transition("PENDING_APPROVAL", "GAP_ANALYZED"))  # 重试只在校验/门控前
        self.assertFalse(may_transition("REJECTED", "DETECTED"))
        self.assertFalse(may_transition("ROLLED_BACK", "PUBLISHED"))
        for state in ("REJECTED", "INCOMPLETE", "ROLLED_BACK"):
            self.assertEqual(LEGAL_TRANSITIONS[state], ())

    def test_all_transition_targets_are_known_states(self) -> None:
        from agent_ontology_rsi.governance.contracts import ISSUE_STATES

        for current, items in LEGAL_TRANSITIONS.items():
            self.assertIn(current, ISSUE_STATES)
            for item in items:
                self.assertIn(item.to, ISSUE_STATES)

    def test_pipeline_plus_decision_states_cover_the_state_enum(self) -> None:
        from agent_ontology_rsi.governance.contracts import ISSUE_STATES

        self.assertEqual(len(PIPELINE_STAGES), 7)
        self.assertEqual(
            set(PIPELINE_STAGES)
            | {"PENDING_APPROVAL", "PUBLISHED", "REJECTED", "INCOMPLETE", "ROLLED_BACK"},
            set(ISSUE_STATES),
        )


class DecisionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ledger = InMemoryGovernanceLedger(clock=lambda: NOW)
        self.ledger.create_issue(
            id="iss:x", tenant_id="T_ACME", business_domain="operation_360", title="t",
            reason="r", source="manual", governance_tier="L2", budget=2, base_version="O_demo",
            evidence_refs=["evid:x"], expected_improvements=[],
        )
        for state in ("EVIDENCE_COLLECTED", "GAP_ANALYZED", "PATCH_PROPOSED", "VALIDATED",
                      "IMPACT_ANALYZED", "GATED", "PENDING_APPROVAL"):
            self.ledger.transition("iss:x", to_state=state, actor="governance-engine", reason=state)

    def _decide(self, role, decision="approve", revision=None, key="k1", reason="r"):
        grant = GOVERNANCE_GRANTS[role]
        return self.ledger.decide(
            grant=grant, subject=f"demo-{role}", role=role, issue_id="iss:x",
            decision=decision, reason=reason,
            expected_revision=self.ledger.fetch("iss:x").revision if revision is None else revision,
            idempotency_key=key,
        )

    def test_approver_can_decide_l2(self) -> None:
        record = self._decide(GOVERNANCE_APPROVER)
        self.assertEqual(record.state, "PUBLISHED")
        self.assertEqual(record.approval["decision"], "approve")

    def test_approver_forbidden_on_l3(self) -> None:
        self.ledger.issues["iss:x"]["governance_tier"] = "L3"
        self.ledger.issues["iss:x"]["owner_binding"] = "data_owner"
        with self.assertRaises(DecisionForbidden):
            self._decide(GOVERNANCE_APPROVER)
        record = self._decide(AUTHORITATIVE_OWNER)
        self.assertEqual(record.state, "PUBLISHED")

    def test_owner_binding_must_match(self) -> None:
        self.ledger.issues["iss:x"]["governance_tier"] = "L3"
        self.ledger.issues["iss:x"]["owner_binding"] = "unbound_role"
        with self.assertRaises(DecisionForbidden):
            self._decide(AUTHORITATIVE_OWNER)

    def test_readonly_roles_cannot_decide(self) -> None:
        for role in (SECURITY_REVIEWER, OPERATOR, TENANT_B_OPERATOR):
            with self.assertRaises((DecisionForbidden,)):
                self._decide(role)

    def test_idempotent_replay_and_conflict(self) -> None:
        first = self._decide(GOVERNANCE_APPROVER, key="same-key", reason="同一请求体")
        self.assertFalse(first.approval.get("replayed"))
        again = self._decide(GOVERNANCE_APPROVER, key="same-key", reason="同一请求体")
        self.assertTrue(again.approval.get("replayed"))
        self.assertEqual(again.state, "PUBLISHED")
        with self.assertRaises(RevisionConflict):
            self._decide(GOVERNANCE_APPROVER, key="same-key", reason="换了请求体")

    def test_stale_revision_rejected(self) -> None:
        with self.assertRaises(RevisionConflict):
            self._decide(GOVERNANCE_APPROVER, revision=3)
        self.assertEqual(self.ledger.fetch("iss:x").state, "PENDING_APPROVAL")

    def test_allowed_actions_tracks_state(self) -> None:
        record = self.ledger.fetch("iss:x")
        self.assertEqual(
            set(allowed_actions(GOVERNANCE_GRANTS[GOVERNANCE_APPROVER], record)), {"approve", "reject"}
        )
        self.assertEqual(allowed_actions(GOVERNANCE_GRANTS[SECURITY_REVIEWER], record), [])


class ReadScopeTests(unittest.TestCase):
    def test_cross_tenant_and_domain_are_404_not_403(self) -> None:
        record = issue("PENDING_APPROVAL", tenant_id="T_ACME", domain="hr_360")
        self.assertFalse(may_read(GOVERNANCE_GRANTS[OPERATOR], record))  # 域外 → 读不到
        north = GovernanceGrant(tenant_id="T_NORTH", domains=("operation_360",))
        self.assertFalse(may_read(north, record))  # 跨租户 → 读不到
        self.assertTrue(may_read(GOVERNANCE_GRANTS[SECURITY_REVIEWER], record))  # 全域只读

    def test_decide_requires_pending_state(self) -> None:
        grant = GovernanceGrant(
            tenant_id="T_ACME", domains=("operation_360",), decide_tiers=("L2",)
        )
        self.assertFalse(may_decide(grant, issue("GATED"), "approve"))
        self.assertFalse(may_decide(grant, issue("PENDING_APPROVAL"), "close"))


class PatchDslSchemaTests(unittest.TestCase):
    VALID = {
        "ADD_CONCEPT": {"op": "ADD_CONCEPT", "concept_id": "term:metric:new", "name": "新指标",
                        "entity_kind": "business_metric", "domain": "operation_360", "summary": "s"},
        "ADD_ALIAS": {"op": "ADD_ALIAS", "concept_id": "term:metric:a", "aliases": ["别名"], "summary": "s"},
        "ADD_PROPERTY": {"op": "ADD_PROPERTY", "concept_id": "term:metric:a", "property_name": "p",
                         "property_type": "enum", "enum_values": ["X"], "summary": "s"},
        "ADD_RELATION": {"op": "ADD_RELATION", "relation_id": "rel:new", "source_id": "term:metric:a",
                         "target_id": "term:metric:b", "relation_type": "derivation", "label": "派生", "summary": "s"},
        "UPDATE_MAPPING": {"op": "UPDATE_MAPPING", "mapping_id": "map:a", "set": {"grain": "monthly"}, "summary": "s"},
        "UPDATE_RULE": {"op": "UPDATE_RULE", "constraint_id": "rule:a",
                        "set": {"severity": "SOFT_GUIDANCE"}, "summary": "s"},
        "DEPRECATE_CONCEPT": {"op": "DEPRECATE_CONCEPT", "concept_id": "term:metric:a",
                              "valid_to": "2027-01-01T00:00:00+00:00", "summary": "s"},
        "MERGE_CONCEPT": {"op": "MERGE_CONCEPT", "from_id": "term:metric:b", "into_id": "term:metric:a", "summary": "s"},
        "SPLIT_CONCEPT": {"op": "SPLIT_CONCEPT", "from_id": "term:metric:a",
                          "into": [{"concept_id": "term:metric:a1", "name": "A1"},
                                   {"concept_id": "term:metric:a2", "name": "A2"}], "summary": "s"},
        "UPDATE_SCHEMA": {"op": "UPDATE_SCHEMA", "mapping_id": "map:a", "added_columns": ["c"],
                          "enum_changes": [{"col": ["V"]}], "summary": "s"},
        "ATTACH_EVIDENCE": {"op": "ATTACH_EVIDENCE", "evidence_id": "evid:n", "target_ids": ["term:metric:a"],
                            "evidence_type": "sql_probe", "title": "t", "summary": "s"},
    }

    def test_all_eleven_ops_parse(self) -> None:
        self.assertEqual(len(self.VALID), len(PATCH_OPS))
        for name in PATCH_OPS:
            ops = parse_patch([self.VALID[name]])
            self.assertEqual(ops[0].op, name)

    def test_rejects_freeform_sql_and_identity_fields(self) -> None:
        for bad in (
            {"op": "ADD_CONCEPT", "sql": "DROP TABLE ontology.term", "concept_id": "x", "name": "n",
             "entity_kind": "domain_concept", "domain": "operation_360", "summary": "s"},
            {"op": "EXECUTE_SQL", "statement": "SELECT 1", "summary": "s"},
            {"op": "ADD_ALIAS", "concept_id": "term:metric:a", "aliases": ["ok"], "summary": "s",
             "actor_role": "authoritative_owner"},
            {"op": "ADD_CONCEPT", "concept_id": "term:metric:ok; DELETE", "name": "n",
             "entity_kind": "domain_concept", "domain": "operation_360", "summary": "s"},
            {"op": "ADD_ALIAS", "concept_id": "term:metric:a", "aliases": ["ok"], "summary": "   "},
            {"op": "UPDATE_MAPPING", "mapping_id": "map:a", "set": {}, "summary": "s"},
        ):
            with self.assertRaises(InvalidPatch, msg=str(bad)):
                parse_patch([bad])

    def test_patch_list_is_bounded(self) -> None:
        with self.assertRaises(InvalidPatch):
            parse_patch([self.VALID["ADD_ALIAS"]] * 25)


class PatchGuardTests(unittest.TestCase):
    def test_add_concept_and_alias_flow(self) -> None:
        graph = fresh_graph()
        applied = patch_mod.apply_patch(graph, parse_patch([
            self._add(),
            {"op": "ADD_ALIAS", "concept_id": "term:metric:campaign_roi", "aliases": ["投放 ROI"], "summary": "s"},
        ]), source_tier="L2", now=NOW)
        new_row = graph.primary_term("term:metric:campaign_roi")
        self.assertIsNotNone(new_row)
        self.assertEqual(new_row["track"], "adaptive")  # L1 等级 → 自适应轨
        self.assertEqual(new_row["aliases"], ["投放 ROI"])
        self.assertEqual(applied[0]["new"]["term_id"], "term:metric:campaign_roi")

    @staticmethod
    def _add():
        return {"op": "ADD_CONCEPT", "concept_id": "term:metric:campaign_roi", "name": "投放ROI",
                "entity_kind": "business_metric", "domain": "operation_360",
                "governance_tier": "L1", "summary": "新增营销指标"}

    def test_authority_override_guard(self) -> None:
        ops = [{"op": "UPDATE_MAPPING", "mapping_id": "map:a", "set": {"priority": 5}, "summary": "s"}]
        with self.assertRaises(patch_mod.GuardViolation) as ctx:
            patch_mod.apply_patch(fresh_graph(), parse_patch(ops), source_tier="L1", now=NOW)
        self.assertEqual(ctx.exception.code, "AUTHORITY_OVERRIDE")
        # 权威通道则放行
        graph = fresh_graph()
        patch_mod.apply_patch(graph, parse_patch(ops), source_tier="L2", now=NOW)
        self.assertEqual(graph.mapping("map:a")["priority"], 5)

    def test_add_relation_rejects_dangling_and_self_loop(self) -> None:
        with self.assertRaises(patch_mod.GuardViolation):
            apply([{"op": "ADD_RELATION", "relation_id": "rel:x", "source_id": "term:metric:a",
                    "target_id": "term:metric:missing", "relation_type": "derivation", "label": "x", "summary": "s"}])
        with self.assertRaises(patch_mod.GuardViolation) as ctx:
            apply([{"op": "ADD_RELATION", "relation_id": "rel:x", "source_id": "term:metric:a",
                    "target_id": "term:metric:a", "relation_type": "derivation", "label": "x", "summary": "s"}])
        self.assertEqual(ctx.exception.code, "CYCLE")

    def test_merge_rewires_and_retires_source(self) -> None:
        graph = fresh_graph(relations=[{
            "relation_id": "rel:ab", "source_id": "term:metric:b", "target_id": "term:metric:a",
            "relation_type": "derivation", "expired_at": None, "ontology_ver": "O_demo_cX",
        }])
        apply([{"op": "MERGE_CONCEPT", "from_id": "term:metric:b", "into_id": "term:metric:a", "summary": "s"}],
              graph=graph)
        # b 的边重挂到 a 后成为自环 → 直接退役，关系表里不再留下自引用。
        self.assertTrue(all(e["source_id"] != e["target_id"] for e in graph.relations))
        retired = [row for row in graph.terms if row["term_id"] == "term:metric:b"]
        self.assertTrue(all(row["valid_to"] == NOW for row in retired))
        self.assertIn("b", graph.primary_term("term:metric:a")["aliases"] or [])

    def test_split_products_are_adaptive_drafts(self) -> None:
        graph = fresh_graph()
        apply([{"op": "SPLIT_CONCEPT", "from_id": "term:metric:a",
                "into": [{"concept_id": "term:metric:a1", "name": "A1"},
                         {"concept_id": "term:metric:a2", "name": "A2"}], "summary": "s"}], graph=graph)
        for new_id in ("term:metric:a1", "term:metric:a2"):
            row = graph.primary_term(new_id)
            self.assertEqual(row["track"], "adaptive")
            self.assertEqual(row["governance_tier"], "L1_ADAPTIVE")

    def test_deprecate_temporal_guard(self) -> None:
        graph = fresh_graph()
        with self.assertRaises(patch_mod.GuardViolation) as ctx:
            patch_mod.apply_patch(graph, parse_patch([
                {"op": "DEPRECATE_CONCEPT", "concept_id": "term:metric:a",
                 "valid_to": "2025-01-01T00:00:00+00:00", "summary": "s"}]), source_tier="L2", now=NOW)
        self.assertEqual(ctx.exception.code, "TEMPORAL")
        patch_mod.apply_patch(graph, parse_patch([
            {"op": "DEPRECATE_CONCEPT", "concept_id": "term:metric:a",
             "valid_to": "2027-01-01T00:00:00+00:00", "summary": "s"}]), source_tier="L2", now=NOW)
        self.assertEqual(graph.primary_term("term:metric:a")["valid_to"], datetime(2027, 1, 1, tzinfo=timezone.utc))

    def test_update_schema_records_drift_profile(self) -> None:
        graph = fresh_graph()
        apply([{"op": "UPDATE_SCHEMA", "mapping_id": "map:a", "added_columns": ["fulfillment_channel"],
                "removed_columns": [], "enum_changes": [{"contract_status": ["CANCELLED"]}], "summary": "s"}],
              graph=graph)
        profile = graph.mapping("map:a")["schema_profile"]
        self.assertIn("fulfillment_channel", profile["registered_columns"])
        self.assertEqual(profile["enum_changes"], [{"contract_status": ["CANCELLED"]}])

    def test_attach_evidence_rejects_dangling_target(self) -> None:
        with self.assertRaises(patch_mod.GuardViolation) as ctx:
            apply([{"op": "ATTACH_EVIDENCE", "evidence_id": "evid:x", "target_ids": ["term:metric:nope"],
                    "evidence_type": "sql_probe", "title": "t", "summary": "s"}])
        self.assertEqual(ctx.exception.code, "REFERENCE")


class ProbeContractTests(unittest.TestCase):
    SOURCE = {
        "source_key": "ps:a", "mapping_id": "map:a", "tenant_id": "T_ACME",
        "table_name": "tbl_a", "columns": [{"name": "status"}, {"name": "amount"}],
        "filterable_columns": ["status"],
    }

    def test_registry_is_the_only_entrypoint(self) -> None:
        with self.assertRaises(InvalidPatch):
            probe_mod.registration_for([self.SOURCE], "map:unregistered")
        self.assertEqual(probe_mod.registration_for([self.SOURCE], "map:a")["table_name"], "tbl_a")

    def test_filter_compilation(self) -> None:
        where, params = probe_mod._compile_filter(self.SOURCE, {"status": "SIGNED"})
        self.assertEqual(where, " WHERE status = %(f0)s")
        self.assertEqual(params, {"f0": "SIGNED"})
        where, params = probe_mod._compile_filter(self.SOURCE, {"status": {"in": ["A", "B"]}})
        self.assertIn("= ANY(%(f0)s)", where)
        where, _ = probe_mod._compile_filter(self.SOURCE, {"status": {"is_null": True}})
        self.assertEqual(where, " WHERE status IS NULL")
        for bad in ({"amount": {"eq": 1}}, {"status": {"like": "%"}},
                    {"status": {"eq": 1, "in": [1]}}, {"status": {"in": []}}):
            with self.assertRaises(InvalidPatch, msg=str(bad)):
                probe_mod._compile_filter(self.SOURCE, bad)

    def test_distribution_and_non_null_rate(self) -> None:
        rows = [{"status": "A"}, {"status": None}, {"status": "B"}, {"status": "B"}]
        dist, nn = probe_mod._distribution(rows, ["status"])
        self.assertEqual(dist["status"], {"B": 2, "A": 1})
        self.assertEqual(nn["status"], 0.75)

    def test_revalidate_accepts_both_spec_shapes(self) -> None:
        probe_result = {"distributions": {"status": {"SIGNED": 3, "CANCELLED": 1}},
                        "non_null_rate": {"status": 1.0}, "columns": ["status"]}
        for expected in ({"status": {"enum": ["SIGNED", "DRAFT"]}}, {"status": ["SIGNED", "DRAFT"]}):
            verdict = probe_mod.revalidate_evidence(
                {"evidence_id": "evid:x", "observed_sample": expected}, probe_result
            )
            self.assertTrue(verdict["stale"], str(expected))
            self.assertIn("CANCELLED", verdict["diffs"][0]["unexpected_values"])
            self.assertIn("DRAFT", verdict["diffs"][0]["missing_values"])

    def test_revalidate_ttl(self) -> None:
        verdict = probe_mod.revalidate_evidence(
            {"evidence_id": "e", "observed_sample": {}, "verified_at": datetime(2026, 1, 1, tzinfo=timezone.utc)},
            {"distributions": {}, "non_null_rate": {}, "columns": []},
            ttl_days=30, now=NOW,
        )
        self.assertTrue(verdict["stale"])
        self.assertIn("TTL", verdict["reasons"][0])


class EvaluationMathTests(unittest.TestCase):
    def test_predictions_met_by_measured_delta(self) -> None:
        paired = {"deltas_pp": {"entity_recall@5": 12.5, "task_pass_rate": 0.0}}
        rows = verify_predictions(
            [{"metric": "entity_recall@5", "min_delta_pp": 10.0},
             {"metric": "task_pass_rate", "min_delta_pp": 5.0},
             {"metric": "subgraph_f1", "min_delta_pp": 0.0}],
            paired,
            {"stale_fixed_rate": 0.0},
        )
        self.assertEqual([r["met"] for r in rows], [True, False, False])  # subgraph_f1 未测得 → 不成立

    def test_stale_evidence_fixed_measured_from_l2(self) -> None:
        rows = verify_predictions(
            [{"metric": "stale_evidence_fixed", "min_delta_pp": 50.0}],
            {"deltas_pp": {}},
            {"stale_fixed_rate": 1.0},
        )
        self.assertTrue(rows[0]["met"])
        self.assertEqual(rows[0]["measured_delta_pp"], 100.0)

    def test_l2_empty_probes_pass_trivially(self) -> None:
        report = l2_facts_report([])
        self.assertTrue(report["passed"])
        self.assertEqual(report["metrics"]["stale_fixed_rate"], 0.0)

    def test_l2_probe_failure_fails_gate(self) -> None:
        report = l2_facts_report([{"stale_parent": False, "stale_candidate": False, "probe_failed": True}])
        self.assertFalse(report["passed"])


class ImpactTests(unittest.TestCase):
    def graph(self):
        graph = fresh_graph(terms=[term("term:metric:s"), term("term:metric:m"), term("term:metric:n")],
                            relations=[
                                self._edge("r1", "term:metric:s", "term:metric:m", "derivation"),
                                self._edge("r2", "term:metric:m", "term:metric:n", "composition"),
                                # 回程 association 也参与传播：visited 必须挡住无限循环
                                self._edge("r3", "term:metric:n", "term:metric:s", "association"),
                            ])
        return graph

    @staticmethod
    def _edge(rel_id: str, src: str, dst: str, kind: str) -> dict:
        return {
            "relation_id": rel_id, "source_id": src, "target_id": dst, "relation_type": kind,
            "valid_from": datetime(2026, 1, 1, tzinfo=timezone.utc), "valid_to": None, "expired_at": None,
        }

    def test_bfs_depths_and_cycle_protection(self) -> None:
        items = analyze_impact(self.graph(), ["term:metric:s"], agents=[], now=NOW)
        hops = {i["id"]: i["hop"] for i in items if i["kind"] in ("concept", "metric")}
        self.assertEqual(hops, {"term:metric:m": 1, "term:metric:n": 2})

    def test_rules_and_agents_attach(self) -> None:
        graph = self.graph()
        graph.constraints.append({
            "constraint_id": "rule:m", "target_ids": ["term:metric:m"], "expired_at": None,
            "natural_language_rule": "口径", "title": "口径",
        })
        agents = [{"agent_id": "agent:x", "label": "X", "watches": ["term:metric:n"]}]
        items = analyze_impact(graph, ["term:metric:s"], agents=agents, now=NOW)
        kinds = {i["id"]: i["kind"] for i in items}
        self.assertEqual(kinds.get("rule:m"), "rule")
        self.assertEqual(kinds.get("agent:x"), "agent")

    def test_expired_edges_do_not_propagate(self) -> None:
        graph = self.graph()
        graph.relations[0]["expired_at"] = NOW
        items = analyze_impact(graph, ["term:metric:s"], agents=[], now=NOW)
        self.assertEqual(items, [])

    def test_max_hops_cap(self) -> None:
        graph = self.graph()
        graph.terms.append(term("term:metric:o"))
        graph.relations.append(self._edge("r4", "term:metric:n", "term:metric:o", "derivation"))
        graph.relations.append(self._edge("r5", "term:metric:o", "term:metric:p", "derivation"))
        graph.terms.append(term("term:metric:p"))
        items = analyze_impact(graph, ["term:metric:s"], agents=[], now=NOW, max_hops=2)
        self.assertNotIn("term:metric:p", {i["id"] for i in items})


class SeedDocumentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.doc = json.loads(SEED_FILE.read_text(encoding="utf-8"))
        cls.ops = [
            op for i in cls.doc["issues"] for proposal in i.get("proposals", []) for op in proposal
        ]

    def test_document_header_and_uniqueness(self) -> None:
        self.assertEqual(self.doc["governance_version"], "gov-v1")
        self.assertEqual(self.doc["tenant_id"], "T_ACME")
        self.assertEqual(self.doc["base_version"], "O_demo")
        self.assertEqual(len({i["id"] for i in self.doc["issues"]}), len(self.doc["issues"]))
        self.assertEqual(len({e["dedupe_key"] for e in self.doc["events"]}), 5)

    def test_five_workload_triggers_covered(self) -> None:
        kinds = {e["kind"] for e in self.doc["events"]}
        self.assertEqual(kinds, {"workload_cold_start", "trace_cluster", "user_correction",
                                 "schema_drift", "authoritative_release"})

    def test_eleven_ops_all_appear_in_proposals(self) -> None:
        names = {o["op"] for o in self.ops}
        self.assertEqual(names, set(PATCH_OPS))

    def test_every_issue_has_evidence_and_falsifiable_predictions(self) -> None:
        for spec in self.doc["issues"]:
            self.assertTrue(spec["evidence_refs"], spec["id"])
            self.assertTrue(spec["expected_improvements"], spec["id"])
            for pred in spec["expected_improvements"]:
                self.assertGreaterEqual(pred["target"], pred["baseline"])

    def test_ops_parse_and_summaries_present(self) -> None:
        for spec in self.doc["issues"]:
            for index, proposal in enumerate(spec.get("proposals", [])):
                parsed = parse_patch(proposal)
                self.assertTrue(all(op.summary.strip() for op in parsed))

    def test_probe_fixtures_match_registry(self) -> None:
        # 物理列清单与 0006 的 probe_sources 三张替身表一致（登记列是 SELECT 白名单）。
        physical = {
            "dws_contract_summary": {"contract_id", "contract_status", "contract_amt_cny", "signed_date",
                                     "internal_transfer", "fulfillment_channel", "snapshot_month"},
            "dws_campaign_cost": {"campaign_id", "campaign_status", "cost_cny", "settle_flag",
                                  "region_code", "stat_month"},
            "dws_headcount_snapshot": {"stat_date", "org_unit_id", "headcount", "cost_center"},
        }
        registered = {p["table_name"]: p for p in self.doc["probe_sources"]}
        for table, rows in self.doc["probe_data"].items():
            self.assertIn(table, registered)
            columns = {c["name"] for c in registered[table]["columns"]}
            self.assertTrue(columns <= physical[table], f"{table} 登记了未建物理列")
            for row in rows:
                self.assertTrue(set(row) <= physical[table], f"{table} 出现未建物理列")
            for column in registered[table]["filterable_columns"]:
                self.assertIn(column, physical[table])

    def test_issue_evidence_targets_resolve_within_seed_or_base(self) -> None:
        seed_evidences = {o["evidence_id"] for o in self.ops if o["op"] == "ATTACH_EVIDENCE"}
        ontology_doc = json.loads(
            (SEED_FILE.parent / "ontology-v1.json").read_text(encoding="utf-8")
        )
        base_evidences = {row["evidence_id"] for row in ontology_doc["evidences"]}
        for spec in self.doc["issues"]:
            for ref in spec["evidence_refs"]:
                self.assertIn(ref, seed_evidences | base_evidences, f"{spec['id']} 引用 {ref}")


class SignalTriageTests(unittest.TestCase):
    """五类 Demo 信号登记即分诊：开单确定、重复不多开、非信号不开单。"""

    def setUp(self) -> None:
        self.ledger = InMemoryGovernanceLedger(clock=lambda: NOW)

    def _event(self, *, kind: str, event_id: str, **payload) -> dict:
        return {
            "event_id": event_id,
            "kind": kind,
            "dedupe_key": event_id,
            "tenant_id": "T_ACME",
            "business_domain": "operation_360",
            "occurred_at": NOW,
            "payload": payload,
        }

    def test_supported_signal_creates_a_visible_issue(self) -> None:
        for kind, payload in (
            ("workload_cold_start", {"query": "线索转化"}),
            ("trace_cluster", {"cluster": "funnel_gap"}),
            ("user_correction", {"term_id": "term:metric:contract_amount"}),
            ("schema_drift", {"table": "dw_fin.dws_contract_summary"}),
            ("authoritative_release", {"doc": "org_master_v3"}),
        ):
            self.assertTrue(self.ledger.register_event(self._event(kind=kind, event_id=f"evt:{kind}", **payload)))
        queue = {record.id for record in self.ledger.queue()}
        for kind in ("workload_cold_start", "trace_cluster", "user_correction", "schema_drift", "authoritative_release"):
            self.assertTrue(any(issue_id.startswith(f"iss:evt_triage_{kind}_") for issue_id in queue), kind)

    def test_repeated_signal_reuses_the_same_issue(self) -> None:
        self.ledger.register_event(self._event(kind="schema_drift", event_id="evt:a", table="dw_a"))
        self.ledger.register_event(self._event(kind="schema_drift", event_id="evt:b", table="dw_a"))
        triaged = [record.id for record in self.ledger.queue() if "evt_triage" in record.id]
        self.assertEqual(len(triaged), 1)
        self.assertEqual(self.ledger.events["evt:b"]["issue_id"], triaged[0])

    def test_distinct_anchor_opens_a_separate_issue(self) -> None:
        self.ledger.register_event(self._event(kind="schema_drift", event_id="evt:a", table="dw_a"))
        self.ledger.register_event(self._event(kind="schema_drift", event_id="evt:b", table="dw_b"))
        self.assertEqual(len([r for r in self.ledger.queue() if "evt_triage" in r.id]), 2)

    def test_non_signal_events_are_rejected_at_the_ledger_surface(self) -> None:
        # 与 PG governance.event.kind 约束同一语义：订单/指标数值等普通数据更新走
        # 数据管线，登记治理账本本身就被拒绝，永无开单可能。
        for kind in ("order_update", "metric_value_refresh", "data_pipeline_batch"):
            with self.assertRaises(ValueError):
                self.ledger.register_event(self._event(kind=kind, event_id=f"evt:{kind}", table="dw_a"))
        self.assertEqual(self.ledger.queue(), [])
        self.assertEqual(self.ledger.unlinked_signal_events(), [])

    def test_pre_linked_seed_events_are_not_retriaged(self) -> None:
        event = self._event(kind="schema_drift", event_id="evt:seed", table="dw_a")
        event["issue_id"] = "iss:evt_schema_drift_contract"
        self.ledger.register_event(event)
        self.assertEqual([r.id for r in self.ledger.queue()], [])

    def test_prediction_mirror_matches_seed(self) -> None:
        """分诊预测模板与同 kind 种子工单对拍，防止两处口径悄悄漂移。"""
        from agent_ontology_rsi.governance.triage import PREDICTIONS_BY_KIND

        doc = json.loads(SEED_FILE.read_text(encoding="utf-8"))
        by_kind = {issue["source"]: issue for issue in doc["issues"] if issue["source"] in PREDICTIONS_BY_KIND}
        self.assertEqual(set(by_kind), set(PREDICTIONS_BY_KIND))
        for kind, issue in by_kind.items():
            self.assertEqual(
                {(r["metric"], r["min_delta_pp"]) for r in issue["expected_improvements"]},
                {(r["metric"], r["min_delta_pp"]) for r in PREDICTIONS_BY_KIND[kind]},
                kind,
            )

    def test_authoritative_release_gets_an_approvable_binding(self) -> None:
        self.ledger.register_event(self._event(kind="authoritative_release", event_id="evt:rel", doc="org_master_v3"))
        record = next(r for r in self.ledger.queue() if "evt_triage" in r.id)
        self.assertEqual(record.tier, "L3")
        self.assertEqual(record.owner_binding, "org_master_owner")

    def test_l4_task_execution_drives_the_reader_and_anchors_results(self) -> None:
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.evaluation import EvaluationHarness, paired_evaluation

        operations: list[str] = []

        class Reader:
            def browse(self, scope, **query):
                operations.append(f"browse:{scope.ontology_ver}")
                return SimpleNamespace(results=[SimpleNamespace(id="term:independent", score=1.0)])

            def resolve(self, scope, request):
                operations.append(f"resolve:{scope.ontology_ver}")
                return SimpleNamespace(terms=[], relations=[], mappings=[], constraints=[])

        harness = EvaluationHarness(
            Reader(),
            SimpleNamespace(ontology_ver="O_demo"),
            SimpleNamespace(ontology_ver="O_demo_cx_a1"),
            [],
            [{"task_id": "t04-independent-task", "query": "按口径执行合同金额查询",
              "expected_terms": ["term:independent"]}],
        )
        report = paired_evaluation(harness)
        self.assertEqual(sorted(set(operations.split(":")[0] for operations in operations)), ["browse", "resolve"])
        for side in ("parent", "candidate"):
            l4 = report[side]["l4"]
            self.assertEqual(l4["tasks"], 1)
            self.assertEqual(l4["executed"], 1)
            self.assertEqual(l4["pass_rate"], 1.0)
            self.assertEqual(l4["per_task"][0]["tool_events"], ["browse", "resolve"])
            self.assertEqual(len(l4["per_task"][0]["trace_anchor"]), 32)
        self.assertEqual(
            paired_evaluation(harness)["candidate"]["l4"]["per_task"][0]["trace_anchor"],
            report["candidate"]["l4"]["per_task"][0]["trace_anchor"],
            "任务锚点必须对同一输入确定（可回溯、可复跑）",
        )

    def test_l4_fails_when_the_agent_task_chain_breaks(self) -> None:
        """任务链断在第二个工具上时不能算通过：resolve 事件缺失即判负。

        AgentScope 把工具异常转成 error 结果块继续推进，所以裁决只能看
        真实发生的语义事件与观测集合，而不是看 Agent 是否报错。
        """
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.agent_task import run_question

        class Reader:
            def browse(self, scope, **query):
                return SimpleNamespace(results=[SimpleNamespace(id="term:independent", score=1.0)])

            def resolve(self, scope, request):
                raise RuntimeError("reader unavailable")

        outcome = run_question(
            {"task_id": "t04-broken", "query": "按口径执行合同金额查询", "expected_terms": ["term:independent"]},
            reader=Reader(), scope=SimpleNamespace(ontology_ver="O_demo"), seed=20261211,
        )
        self.assertFalse(outcome["passed"])
        self.assertEqual(outcome["tool_events"], ["browse"])
        self.assertEqual(outcome["observed_constraints"], [])

    def test_l4_reports_model_failures_as_errors_not_crashes(self) -> None:
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.agent_task import run_question

        class Reader:
            def browse(self, scope, **query):
                raise RuntimeError("browse unavailable")

            def resolve(self, scope, request):
                return SimpleNamespace(terms=[], relations=[], mappings=[], constraints=[])

        outcome = run_question(
            {"task_id": "t04-broken-browse", "query": "q", "expected_terms": ["term:independent"]},
            reader=Reader(), scope=SimpleNamespace(ontology_ver="O_demo"), seed=20261211,
        )
        self.assertFalse(outcome["passed"])
        self.assertEqual(outcome["observed_terms"], [])

    def test_l4_requires_the_expected_concepts_actually_retrieved(self) -> None:
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.agent_task import run_question

        class Reader:
            def browse(self, scope, **query):
                return SimpleNamespace(results=[SimpleNamespace(id="term:other", score=1.0)])

            def resolve(self, scope, request):
                return SimpleNamespace(terms=[], relations=[], mappings=[], constraints=[])

        outcome = run_question(
            {"task_id": "t04-miss", "query": "合同额", "expected_terms": ["term:independent"]},
            reader=Reader(), scope=SimpleNamespace(ontology_ver="O_demo"), seed=20261211,
        )
        self.assertFalse(outcome["passed"])
        self.assertIn("term:other", outcome["observed_terms"])

    def test_l4_constraint_expectation_is_checked_against_resolved_rules(self) -> None:
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.agent_task import run_question

        class Reader:
            def browse(self, scope, **query):
                return SimpleNamespace(results=[SimpleNamespace(id="term:metric:contract_amount", score=1.0)])

            def resolve(self, scope, request):
                return SimpleNamespace(
                    terms=[SimpleNamespace(id="term:metric:contract_amount")],
                    relations=[], mappings=[],
                    constraints=[SimpleNamespace(id="rule:caliber_cny_wan")],
                )

        scope = SimpleNamespace(ontology_ver="O_demo")
        task = {
            "task_id": "t04-constraint", "query": "合同额口径",
            "expected_terms": ["term:metric:contract_amount"],
            "expected_constraints": ["rule:caliber_cny_wan"],
        }
        self.assertTrue(run_question(task, reader=Reader(), scope=scope, seed=20261211)["passed"])
        task_missing = {**task, "expected_constraints": ["rule:absent"]}
        self.assertFalse(run_question(task_missing, reader=Reader(), scope=scope, seed=20261211)["passed"])


class L4BusinessOutcomeTests(unittest.TestCase):
    """L4 按真实业务输出判定：正确术语伴随缺失/错误的业务结果必须判失败。"""

    TASK = {
        "task_id": "t04-east-signed",
        "query": "华东区域 2026 年已签约合同额是多少万元？请给出业务数值。",
        "expected_terms": ["term:metric:contract_amount"],
        "expected_outcome": {
            "tool_results": {
                "amount_wan": "2450.00", "contract_count": 3, "caliber": "signed",
                "applied": True, "constraint_id": "rule:demo_signed_contracts",
            },
            "answer_contains": ["2450.00", "万元", "rule:demo_signed_contracts"],
        },
    }

    @staticmethod
    def _reader():
        from types import SimpleNamespace

        class Reader:
            def browse(self, scope, **query):
                return SimpleNamespace(results=[SimpleNamespace(id="term:metric:contract_amount", score=1.0)])

            def resolve(self, scope, request):
                return SimpleNamespace(
                    terms=[SimpleNamespace(id="term:metric:contract_amount")],
                    relations=[], mappings=[], constraints=[],
                )

        return Reader()

    @staticmethod
    def _data(amount="2450.00", count=3):
        class Data:
            def contract_metric(self, region, signed_year, caliber):
                return {"amount_wan": amount, "contract_count": count}

            def mandatory_constraint(self):
                return {
                    "constraint_id": "rule:demo_signed_contracts",
                    "mandatory_caliber": "signed",
                    "rule": "合同额统计口径固定为已签约",
                }

        return Data()

    def _run(self, task, data=None):
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.agent_task import run_question

        return run_question(
            task, reader=self._reader(), scope=SimpleNamespace(ontology_ver="O_demo"),
            seed=20261211, data=data,
        )

    def test_business_task_passes_only_with_real_matching_output(self) -> None:
        outcome = self._run(self.TASK, data=self._data())
        self.assertTrue(outcome["passed"])
        self.assertEqual(outcome["tool_events"], ["browse", "resolve"])
        self.assertEqual(outcome["business_events"], ["query_contract_metric"])
        self.assertTrue(outcome["business_required"])
        self.assertIn("2450.00 万元", outcome["answer"])
        self.assertIn("rule:demo_signed_contracts", outcome["answer"])

    def test_wrong_business_value_fails_despite_correct_terms(self) -> None:
        outcome = self._run(self.TASK, data=self._data(amount="9999.00", count=9))
        self.assertFalse(outcome["passed"])
        self.assertIn("term:metric:contract_amount", outcome["observed_terms"])
        self.assertIn("业务输出与期望不符", outcome["outcome_reason"])

    def test_demanded_value_without_execution_fails_despite_correct_terms(self) -> None:
        plain = {k: v for k, v in self.TASK.items() if k != "expected_outcome"}
        outcome = self._run(plain)  # 无只读快照 → 取数无法执行
        self.assertFalse(outcome["passed"])
        self.assertIn("term:metric:contract_amount", outcome["observed_terms"])
        self.assertIn("未执行", outcome["outcome_reason"])

    def test_demanded_value_with_execution_passes_and_reports_number(self) -> None:
        plain = {k: v for k, v in self.TASK.items() if k != "expected_outcome"}
        outcome = self._run(plain, data=self._data())
        self.assertTrue(outcome["passed"])
        self.assertIn("2450.00", outcome["answer"])
        self.assertIn("万元", outcome["answer"])

    def test_semantic_task_conclusion_token_is_enforced(self) -> None:
        semantic = {
            "task_id": "t04-semantic",
            "query": "合同额口径概念说明",
            "expected_terms": ["term:metric:contract_amount"],
            "expected_outcome": {"answer_contains": ["rule:absent_conclusion"]},
        }
        outcome = self._run(semantic)
        self.assertFalse(outcome["passed"])
        self.assertFalse(outcome["business_required"])
        self.assertIn("缺少期望结论", outcome["outcome_reason"])

    def test_seed_business_task_expected_outputs_mirror_demo_truth(self) -> None:
        from decimal import Decimal

        doc = json.loads(SEED_FILE.read_text(encoding="utf-8"))
        demo = json.loads((SEED_FILE.parent / "demo-v1.json").read_text(encoding="utf-8"))
        tasks = {t["task_id"]: t for t in doc["tasks"]}
        self.assertIn("task:east_signed_amount", tasks)
        for task in tasks.values():
            self.assertIn("expected_outcome", task, task["task_id"])
            self.assertTrue(task.get("evidence"), f"{task['task_id']} 缺少可追溯配对证据说明")
        expected = tasks["task:east_signed_amount"]["expected_outcome"]["tool_results"]
        rows = [
            c for c in demo["contracts"]
            if c["region"] == "华东" and int(c["signed_year"]) == 2026 and c["caliber"] == "signed"
        ]
        total = sum((Decimal(str(c["amount_wan"])) for c in rows), Decimal("0"))
        self.assertEqual(f"{total:.2f}", expected["amount_wan"])
        self.assertEqual(len(rows), expected["contract_count"])
        blocker = next(
            c for c in demo["constraints"]
            if c["severity"] == "blocker" and c.get("mandatory_caliber")
        )
        self.assertEqual(blocker["constraint_id"], expected["constraint_id"])
        self.assertEqual(blocker["mandatory_caliber"], expected["caliber"])
        self.assertTrue(expected["applied"])


class L4SnapshotBindingTests(unittest.TestCase):
    """L4 业务数据绑定声明快照：投影确定性、种子镜像与缺失时的可理解诊断。"""

    def test_projection_hash_is_deterministic_and_amount_canonical(self) -> None:
        from agent_ontology_rsi.governance.snapshot import build_projection

        doc = {
            "demo_version": "demo-v1",
            "contracts": [
                {"contract_id": "C2", "region": "华东", "signed_year": 2026, "amount_wan": 800.0, "caliber": "signed"},
                {"contract_id": "C1", "region": "华东", "signed_year": 2026, "amount_wan": "1200", "caliber": "signed"},
            ],
            "constraints": [
                {"constraint_id": "rule:a", "severity": "blocker", "mandatory_caliber": "signed", "rule": "口径"},
            ],
        }
        first = build_projection(doc)
        self.assertEqual(first["content_sha256"], build_projection(doc)["content_sha256"])
        self.assertEqual([row[3] for row in first["contracts"]], ["1200.00", "800.00"])
        doc["contracts"][0]["amount_wan"] = 900.0
        self.assertNotEqual(first["content_sha256"], build_projection(doc)["content_sha256"])

    def test_projection_mirrors_versioned_demo_seed_truth(self) -> None:
        from decimal import Decimal

        from agent_ontology_rsi.governance.snapshot import build_projection

        demo = json.loads((SEED_FILE.parent / "demo-v1.json").read_text(encoding="utf-8"))
        projection = build_projection(demo)
        rows = [c for c in projection["contracts"] if c[1] == "华东" and c[2] == 2026 and c[4] == "signed"]
        total = sum((Decimal(row[3]) for row in rows), Decimal("0"))
        self.assertEqual(f"{total:.2f}", "2450.00")
        self.assertEqual(len(rows), 3)
        self.assertIn("rule:demo_signed_contracts", [row[0] for row in projection["constraints"]])

    def test_snapshot_unavailable_yields_readable_failure_not_crash(self) -> None:
        from agent_ontology_rsi.governance.snapshot import SnapshotUnavailable

        class Broken:
            def contract_metric(self, region, signed_year, caliber):
                raise SnapshotUnavailable("治理业务快照 D_iter2_20261211 缺失：请先运行 governance-bootstrap")

            def mandatory_constraint(self):
                raise SnapshotUnavailable("治理业务快照 D_iter2_20261211 缺失：请先运行 governance-bootstrap")

        task = {
            "task_id": "t04-snapshot-missing",
            "query": "华东区域 2026 年已签约合同额是多少万元？请给出业务数值。",
            "expected_terms": ["term:metric:contract_amount"],
            "expected_outcome": {"tool_results": {"amount_wan": "2450.00", "contract_count": 3}},
        }
        outcome = L4BusinessOutcomeTests()._run(task, data=Broken())
        self.assertFalse(outcome["passed"])
        self.assertEqual(outcome["status"], "succeeded")
        self.assertIn("业务快照不可用", outcome["outcome_reason"])
        self.assertIn("governance-bootstrap", outcome["outcome_reason"])
        self.assertEqual(outcome["business_events"], ["query_contract_metric"])

    def test_digest_survives_unavailable_and_anchors_content(self) -> None:
        from agent_ontology_rsi.governance.snapshot import GovernanceSnapshotData, SnapshotUnavailable

        data = GovernanceSnapshotData("postgresql://invalid/none", "D_iter2_20261211")

        def boom() -> dict:
            raise SnapshotUnavailable("不可达")

        data._read_head = boom  # type: ignore[method-assign]
        self.assertIsNone(data.digest())
        with self.assertRaises(SnapshotUnavailable):
            _ = data.content_sha256

    def test_harness_anchor_records_snapshot_digest(self) -> None:
        from types import SimpleNamespace

        from agent_ontology_rsi.governance.evaluation import _harness_anchor

        class Data:
            def digest(self) -> str:
                return "sha-of-projection"

        anchor = _harness_anchor(SimpleNamespace(data=Data()))
        self.assertEqual(anchor["snapshot_content_sha256"], "sha-of-projection")
        plain = _harness_anchor(SimpleNamespace(data=object()))
        self.assertIsNone(plain["snapshot_content_sha256"])


class UserDecisionProtectionTests(unittest.TestCase):
    """装载保护判定：外部真实签批/回滚必须整单绕开，预设重放不受影响。"""

    FLOW = [
        "EVIDENCE_COLLECTED", "GAP_ANALYZED", "PATCH_PROPOSED",
        "VALIDATED", "IMPACT_ANALYZED", "GATED", "PENDING_APPROVAL",
    ]

    def setUp(self) -> None:
        self.ledger = InMemoryGovernanceLedger(clock=lambda: NOW)
        self.document = {"issues": [
            {"id": "iss:preset-reject", "preset_decision": {"idempotency_key": "preset-reject-key"}},
            {"id": "iss:external"},
            {"id": "iss:manual-rollback"},
            {"id": "iss:preset-rollback", "preset_rollback": {"actor": "demo-ops"}},
        ]}

    def _create(self, issue_id: str, *, tier: str = "L2") -> None:
        self.ledger.create_issue(
            id=issue_id, tenant_id="T_ACME", business_domain="operation_360",
            title="t", reason="r", source="manual", governance_tier=tier, budget=2,
            base_version="O_demo", evidence_refs=[], expected_improvements=[],
        )

    def _advance_to_pending(self, issue_id: str) -> None:
        for state in self.FLOW:
            self.ledger.transition(issue_id, to_state=state, actor="governance-engine", reason="flow")

    def _decide(self, issue_id: str, key: str, decision: str = "approve") -> None:
        record = self.ledger.fetch(issue_id)
        self.ledger.decide(
            grant=GOVERNANCE_GRANTS[GOVERNANCE_APPROVER], subject="demo-governance-approver",
            role=GOVERNANCE_APPROVER, issue_id=issue_id, decision=decision, reason=f"decision-{key}",
            expected_revision=record.revision, idempotency_key=key,
        )

    def test_protection_classifier(self) -> None:
        from agent_ontology_rsi.governance.verify import _protected_issues

        self._create("iss:preset-reject")
        self._advance_to_pending("iss:preset-reject")
        self._decide("iss:preset-reject", "preset-reject-key", "reject")

        self._create("iss:external")
        self._advance_to_pending("iss:external")
        self._decide("iss:external", "user-approval-key")

        self._create("iss:manual-rollback")
        self._advance_to_pending("iss:manual-rollback")
        self.ledger.transition("iss:manual-rollback", to_state="PUBLISHED", actor="governance-engine", reason="L1 auto")
        self.ledger.transition("iss:manual-rollback", to_state="ROLLED_BACK", actor="demo-ops", reason="人工回滚")

        self._create("iss:preset-rollback")
        self._advance_to_pending("iss:preset-rollback")
        self.ledger.transition("iss:preset-rollback", to_state="PUBLISHED", actor="governance-engine", reason="L1 auto")
        self.ledger.transition("iss:preset-rollback", to_state="ROLLED_BACK", actor="demo-ops", reason="预设回滚")

        protected, broken = _protected_issues(self.ledger, self.document)
        self.assertEqual(sorted(protected), ["iss:external", "iss:manual-rollback"])
        self.assertEqual(broken, {})
        self.assertEqual(protected["iss:external"].state, "PUBLISHED")

    def test_broken_audit_on_protected_issue_is_flagged(self) -> None:
        from agent_ontology_rsi.governance.verify import _protected_issues

        self._create("iss:external")
        self._advance_to_pending("iss:external")
        self._decide("iss:external", "user-approval-key")
        self.ledger.issues["iss:external"]["revision"] += 1  # 模拟审计链被外力拉断
        protected, broken = _protected_issues(self.ledger, self.document)
        self.assertIn("iss:external", protected)
        self.assertIn("iss:external", broken)


if __name__ == "__main__":
    unittest.main()
