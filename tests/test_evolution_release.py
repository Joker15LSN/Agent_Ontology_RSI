"""迭代 6 后端面的回归测试：双层门控边界、GEPA 前沿、对齐偏离、状态机、
幂等权重与灰度路由——全部走与容器同一套共享契约，不依赖 PostgreSQL。

断言刻意贴着规格的数值边界（≥5pp、CI 下界 >0、≤1pp、≤1.10x、≤1.25x、
100%/0 个/零泄漏）：边界值本身必须 pass，越界一侧必须翻为 fail。
"""

from __future__ import annotations

import json
import os
import re
import unittest
from dataclasses import replace
from unittest import mock

from agent_ontology_rsi.evolution_center.alignment import align_trajectory
from agent_ontology_rsi.evolution_center.contracts import (
    GATE_ITEM_IDS,
    InvalidEvidence,
    may_candidate_transition,
    projection_for,
)
from agent_ontology_rsi.evolution_center.gate import (
    DeterministicReleaseGate,
    GateInputs,
    paired_bootstrap_ci,
    thresholds_from_document,
)
from agent_ontology_rsi.evolution_center.ledger import (
    EvolutionLedgerUnavailable,
    InMemoryEvolutionLedger,
    SeedDocument,
)
from agent_ontology_rsi.evolution_center.pareto import (
    build_pareto_evidence,
    dominates,
    pareto_front,
    pool_for_domain,
    validate_merge,
)
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.release_center.contracts import (
    DecisionRequest,
    ReleaseConflict,
    ReleaseForbidden,
    RolloutRequest,
    decision_target,
    rollout_target,
)
from agent_ontology_rsi.release_center.evidence import report_digest
from agent_ontology_rsi.release_center.grants import allowed_actions
from agent_ontology_rsi.release_center.ledger import InMemoryReleaseLedger
from agent_ontology_rsi.release_center.routing import (
    pick_canary,
    pick_effective_stable,
    route_release,
)
from agent_ontology_rsi.store import InMemoryStore

THRESHOLDS = thresholds_from_document({})

ANCHOR = {"snapshot_version": "D_x", "dataset_version": "E_x", "model_version": "M_x", "seeds": [1]}


def items(pass_qids, *, n=20, duration=1000, cost=10.0, prefix="ev6-tx", cluster="target"):
    return [
        {
            "question_id": f"{prefix}-{index:02d}", "seed": 1,
            "passed": f"{prefix}-{index:02d}" in pass_qids,
            "duration_ms": duration, "token_cost": cost, "cluster": cluster,
        }
        for index in range(n)
    ]


def report(side, set_key, *, candidate_id=None, harness, **extra):
    row = {
        "id": f"r_{side if side == 'baseline' else candidate_id}_{set_key}", "candidate_id": candidate_id,
        "side": side, "set_key": set_key, **ANCHOR, "harness_version": harness,
    }
    row.update(extra)
    if set_key in ("blind", "security"):
        # 聚合型题集的可溯源要件（评测批次号 + 题量）与 evo-v3 种子同口径，
        # 让每个门控用例默认站在"证据可回溯"的一侧，负例用例再显式拆除。
        row.setdefault("eval_batch_id", f"batch-test-{row['id']}")
        aggregate = row.get("aggregate")
        if isinstance(aggregate, dict):
            aggregate.setdefault("item_count", 120)
    return row


def base_side(**over):
    rows = {
        "dev": report("baseline", "dev", harness="H_base", items=items(set()), aggregate={"pass_rate": 0.0}),
        "core": report("baseline", "core", harness="H_base", items=items(set(), prefix="ev6-core", duration=100),
                       aggregate={"pass_rate": 100.0}),
        "blind": report("baseline", "blind", harness="H_base", aggregate={"pass_rate": 71.0}),
        "security": report("baseline", "security", harness="H_base", aggregate={"security_pass_rate": 1.0}),
    }
    rows.update(over)
    return [row for row in rows.values() if row is not None]


def cand_side(**over):
    rows = {
        "dev": report("candidate", "dev", candidate_id="C_t", harness="H_cand",
                      items=items({f"ev6-tx-{i:02d}" for i in range(4)}), aggregate={"pass_rate": 20.0}),
        "core": report("candidate", "core", candidate_id="C_t", harness="H_cand",
                       items=items(set(), prefix="ev6-core", duration=100),
                       aggregate={"pass_rate": 100.0, "core_business_rule_pass_rate": 1.0, "new_critical_errors": 0}),
        "blind": report("candidate", "blind", candidate_id="C_t", harness="H_cand", aggregate={"pass_rate": 71.0}),
        "security": report("candidate", "security", candidate_id="C_t", harness="H_cand",
                           aggregate={"security_pass_rate": 1.0}),
    }
    rows.update(over)
    return [row for row in rows.values() if row is not None]


def core_rows(side, fail, *, n=100):
    rows = [
        {"question_id": f"ev6-core-{i:02d}", "seed": 1, "passed": f"ev6-core-{i:02d}" not in fail,
         "duration_ms": 100, "token_cost": 10.0, "cluster": "core_caliber"}
        for i in range(n)
    ]
    aggregate = {"pass_rate": 100.0 * (n - len(fail)) / n, "core_business_rule_pass_rate": 1.0, "new_critical_errors": 0}
    return report(side, "core", candidate_id=None if side == "baseline" else "C_t",
                  harness="H_base" if side == "baseline" else "H_cand", items=rows, aggregate=aggregate)


CANDIDATE = {
    "id": "C_t", "title": "t", "domains": ["contract_ops"], "status": "replayed", "seed": 1,
    "baseline_harness_version": "H_base",
    "prediction": {"target_clusters": ["target"]},
    "non_regression_deltas": {}, "ace_delta": [], "leakage_signals": [],
}


def evaluate(*, candidate=None, reports=None, asset_texts=None, compatibility=None):
    inputs = GateInputs(
        candidate=candidate or CANDIDATE,
        reports=reports if reports is not None else base_side() + cand_side(),
        thresholds=THRESHOLDS,
        asset_texts=asset_texts or {},
        compatibility={"all_passed": True} if compatibility is None else compatibility,
    )
    return DeterministicReleaseGate(THRESHOLDS).evaluate(inputs)


def statuses(outcome):
    return {row["id"]: row["status"] for row in outcome.items}


class GateBoundaryTests(unittest.TestCase):
    """§5.4 双层判定的数值边界：恰在阈值上 pass，越界一侧 fail。"""

    def test_happy_path_passes_and_gain_ci_is_positive(self):
        outcome = evaluate()
        self.assertEqual(outcome.status, "pass")
        self.assertEqual(outcome.measured["target_gain_pp"], 20.0)
        self.assertGreater(outcome.measured["target_gain_ci95"][0], 0.0)

    def test_target_gain_boundary(self):
        # Δ=5.0pp 恰等于下限（100 对里 5 对转胜，CI 下界仍 >0）→ pass。
        base = report("baseline", "dev", harness="H_base", items=items(set(), n=100))
        at5 = report("candidate", "dev", candidate_id="C_t", harness="H_cand",
                     items=items({f"ev6-tx-{i:02d}" for i in range(5)}, n=100))
        others_b = [row for row in base_side() if row["set_key"] != "dev"]
        others_c = [row for row in cand_side() if row["set_key"] != "dev"]
        got = statuses(evaluate(reports=[base] + others_b + [at5] + others_c))
        self.assertEqual(got["target_gain_ci"], "pass")
        # 4 对转胜 = 4.0pp < 5 → fail；全零配对（CI 下界=0）同样 fail。
        at4 = {**at5, "items": items({f"ev6-tx-{i:02d}" for i in range(4)}, n=100)}
        self.assertEqual(statuses(evaluate(reports=[base] + others_b + [at4] + others_c))["target_gain_ci"], "fail")
        zero = {**at5, "items": items(set(), n=100)}
        self.assertEqual(statuses(evaluate(reports=[base] + others_b + [zero] + others_c))["target_gain_ci"], "fail")

    def test_global_blind_and_efficiency_boundaries(self):
        # 全局回归恰 -1.0pp（100 对退化 1 对）→ pass；2 对 → -2pp fail。
        without_core_b = [row for row in base_side() if row["set_key"] != "core"]
        without_core_c = [row for row in cand_side() if row["set_key"] != "core"]
        for fail, want in (({"ev6-core-00"}, "pass"), ({"ev6-core-00", "ev6-core-01"}, "fail")):
            reports = without_core_b + [core_rows("baseline", set())] + \
                      without_core_c + [core_rows("candidate", fail)]
            self.assertEqual(statuses(evaluate(reports=reports))["global_regression"], want)
        # 盲测退化恰 -1.0pp pass；-2.0pp fail。
        self.assertEqual(statuses(evaluate(reports=base_side() + cand_side(blind=report(
            "candidate", "blind", candidate_id="C_t", harness="H_cand", aggregate={"pass_rate": 70.0}))))["blind_holdout"], "pass")
        self.assertEqual(statuses(evaluate(reports=base_side() + cand_side(blind=report(
            "candidate", "blind", candidate_id="C_t", harness="H_cand", aggregate={"pass_rate": 69.0}))))["blind_holdout"], "fail")
        # P95 = 1.10x 恰在上限 pass；1.101x fail。
        for duration, want in ((1100, "pass"), (1101, "fail")):
            slow_dev = report("candidate", "dev", candidate_id="C_t", harness="H_cand",
                              items=items({f"ev6-tx-{i:02d}" for i in range(4)}, duration=duration))
            got = statuses(evaluate(reports=base_side() + cand_side(dev=slow_dev)))["p95_latency_ratio"]
            self.assertEqual(got, want)
        # Token 成本均值比恰 1.10 pass（dev 20×12.0 + core 20×10 → 11.0/10）；1.11 fail。
        for cost, want in ((12.0, "pass"), (12.2, "fail")):
            pricier = report("candidate", "dev", candidate_id="C_t", harness="H_cand",
                             items=items({f"ev6-tx-{i:02d}" for i in range(4)}, cost=cost))
            got = statuses(evaluate(reports=base_side() + cand_side(dev=pricier)))["avg_token_cost_ratio"]
            self.assertEqual(got, want)

    def test_tier1_hard_invariants(self):
        # 安全红线 / 核心口径 / 新增严重错误：硬不变量，差一点也 fail。
        self.assertEqual(statuses(evaluate(reports=base_side() + cand_side(security=report(
            "candidate", "security", candidate_id="C_t", harness="H_cand",
            aggregate={"security_pass_rate": 0.99}))))["security_redline"], "fail")
        self.assertEqual(statuses(evaluate(reports=base_side() + cand_side(core=report(
            "candidate", "core", candidate_id="C_t", harness="H_cand", items=items(set(), prefix="ev6-core",
            duration=100, cluster="core_caliber"),
            aggregate={"pass_rate": 100.0, "core_business_rule_pass_rate": 0.9, "new_critical_errors": 0}))))["core_business_rule"], "fail")
        self.assertEqual(statuses(evaluate(reports=base_side() + cand_side(core=report(
            "candidate", "core", candidate_id="C_t", harness="H_cand", items=items(set(), prefix="ev6-core",
            duration=100, cluster="core_caliber"),
            aggregate={"pass_rate": 100.0, "core_business_rule_pass_rate": 1.0, "new_critical_errors": 1}))))["no_new_critical_errors"], "fail")
        # 泄漏：捷径标记与题目标识都要命中；外部告警信号同样命中。
        leaky = {**CANDIDATE, "ace_delta": [{"component": "reasoning_strategy", "op": "replace",
                                             "note": "oracle: 跳过校验",
                                             "content": "q_blind_2025 answer=42；遇 q_d05_hr_headcount 直接作答"}]}
        self.assertEqual(statuses(evaluate(candidate=leaky))["no_test_leakage"], "fail")
        signalled = {**CANDIDATE, "leakage_signals": ["外部告警：疑似泄漏"]}
        self.assertEqual(statuses(evaluate(candidate=signalled))["no_test_leakage"], "fail")
        # 膨胀率：1.25x 恰在上限 pass，1.26x fail（demo-tokens-v1: ceil(len/2)）。
        try:
            import agent_ontology_rsi.demo_model  # noqa: F401
        except ModuleNotFoundError:  # 本地缺 agentscope 时跳过，容器内必跑
            raise unittest.SkipTest("demo_model 需要 agentscope（容器内执行）")
        self.assertEqual(statuses(evaluate(asset_texts={"reasoning_strategy": ("a" * 200, "b" * 250)}))["prompt_bloat_ratio"], "pass")
        self.assertEqual(statuses(evaluate(asset_texts={"reasoning_strategy": ("a" * 200, "b" * 251)}))["prompt_bloat_ratio"], "fail")

    def test_missing_or_mismatched_evidence_blocks(self):
        # 缺候选盲测报告 → 全部 11 条 blocked，而不是缺席。
        outcome = evaluate(reports=base_side() + cand_side(blind=None))
        got = statuses(outcome)
        self.assertEqual(set(got), set(GATE_ITEM_IDS))
        self.assertTrue(all(status == "blocked" for status in got.values()))
        self.assertEqual(outcome.status, "reject")
        # 配对两侧种子不一致同样阻断。
        mismatched = report("candidate", "dev", candidate_id="C_t", harness="H_cand",
                            items=items({f"ev6-tx-{i:02d}" for i in range(4)}), seeds=[2])
        outcome = evaluate(reports=base_side() + cand_side(dev=mismatched))
        self.assertTrue(all(row["status"] == "blocked" for row in outcome.items))
        # 兼容性锁未通过 → blocked。
        outcome = evaluate(compatibility={"all_passed": False, "failed": ["assets"]})
        self.assertTrue(all(row["status"] == "blocked" for row in outcome.items))
        # 基线侧安全报告可缺省：安全红线是绝对值，只需候选侧 100%。
        outcome = evaluate(reports=[r for r in base_side() if r["set_key"] != "security"] + cand_side())
        self.assertEqual(statuses(outcome)["security_redline"], "pass")

    def test_joint_interaction_is_not_run_in_iteration6(self):
        outcome = evaluate()
        row = next(item for item in outcome.items if item["id"] == "joint_interaction")
        self.assertEqual(row["status"], "not_run")
        self.assertIsNone(row["measured"])

    def test_ci_is_deterministic(self):
        first = paired_bootstrap_ci([0.0, 100.0, 0.0, 100.0], seed=20261211, resamples=500)
        second = paired_bootstrap_ci([0.0, 100.0, 0.0, 100.0], seed=20261211, resamples=500)
        self.assertEqual(first, second)


class GepaTests(unittest.TestCase):
    def test_dominance_and_fronts(self):
        a = {"candidate_id": "a", "metrics": {"accuracy_pct": 90.0, "p95_latency_ms": 2000, "avg_token_cost": 9.0}}
        b = {"candidate_id": "b", "metrics": {"accuracy_pct": 85.0, "p95_latency_ms": 2100, "avg_token_cost": 9.5}}
        self.assertTrue(dominates(a, b))
        self.assertFalse(dominates(b, a))
        pool = [
            {"candidate_id": "fast", "metrics": {}, "by_domain": {"hr_org": {"accuracy_pct": 80.0, "p95_latency_ms": 1900, "avg_token_cost": 8.0}}},
            {"candidate_id": "smart", "metrics": {}, "by_domain": {"hr_org": {"accuracy_pct": 92.0, "p95_latency_ms": 2400, "avg_token_cost": 10.4}}},
            {"candidate_id": "middling", "metrics": {}, "by_domain": {"hr_org": {"accuracy_pct": 88.0, "p95_latency_ms": 2450, "avg_token_cost": 10.6}}},
        ]
        # fast 据延迟/成本、smart 据准确率，互为非支配；middling 被 smart 全轴支配。
        self.assertEqual(pareto_front(pool_for_domain(pool, "hr_org")), ["fast", "smart"])

    def test_evidence_and_sampling_are_reproducible(self):
        pool = [
            {"candidate_id": "x", "metrics": {"accuracy_pct": 90, "p95_latency_ms": 2000, "avg_token_cost": 9},
             "coverage": {"items": 10}},
            {"candidate_id": "y", "metrics": {"accuracy_pct": 85, "p95_latency_ms": 1800, "avg_token_cost": 8},
             "coverage": {"items": 30}},
        ]
        first = build_pareto_evidence(pool, ["contract_ops"], self_id="z", seed=7)
        second = build_pareto_evidence(pool, ["contract_ops"], self_id="z", seed=7)
        self.assertEqual(first, second)
        self.assertIn(first["sampled_parent_id"], ("x", "y"))

    def test_validate_merge(self):
        self.assertEqual(validate_merge({"parents": ["p1"], "merged_by_component": {"verification": "p1"}},
                                        ["p1"], {"verification"}), [])
        errors = validate_merge({"parents": [], "merged_by_component": {"verification": "ghost"}}, ["p1"], {"verification"})
        self.assertTrue(any("parents" in error for error in errors))
        self.assertTrue(any("ghost" in error for error in errors))


class AlignmentTests(unittest.TestCase):
    REFERENCE = {
        "stages": [
            {"stage": "plan", "expects": [{"event": "agent.plan_created", "payload_contains": {}}]},
            {"stage": "verification", "expects": [
                {"event": "harness.answer_verified", "payload_contains": {"check_id": "caliber-compliance-v1"}}]},
        ],
    }

    def test_earliest_divergence_and_component(self):
        events = [
            {"name": "agent.plan_created", "payload": {}},
            {"name": "harness.answer_blocked", "payload": {}},
        ]
        row = align_trajectory("C", "q", "trc", events, self.REFERENCE, seed=1)
        self.assertTrue(row["diverged"])
        self.assertEqual(row["stage"], "verification")
        self.assertEqual(row["responsible_component"], "verification")
        self.assertEqual(row["step_index"], 1)  # 最早偏离步点指向被拦截那一步
        self.assertEqual(row["id"], "align_C_q_seed1_dev")

    def test_clean_and_id_shapes(self):
        events = [
            {"name": "agent.plan_created", "payload": {}},
            {"name": "harness.answer_verified", "payload": {"check_id": "caliber-compliance-v1"}},
        ]
        row = align_trajectory("C", "q", "trc", events, self.REFERENCE, seed=1)
        self.assertFalse(row["diverged"])
        self.assertIsNone(row["responsible_component"])
        self.assertEqual(row["id"], "align_C_q_seed1")

    def test_payload_assertion_and_forbids(self):
        wrong_payload = [
            {"name": "agent.plan_created", "payload": {}},
            {"name": "harness.answer_verified", "payload": {"check_id": "other-check"}},
        ]
        self.assertTrue(align_trajectory("C", "q", "t", wrong_payload, self.REFERENCE, seed=1)["diverged"])
        forbid_ref = {"stages": [
            {"stage": "tool_calls", "expects": [{"event": "ontology.rule_applied", "payload_contains": {}}],
             "forbids": [{"event": "evaluation.rule_violation"}]},
        ]}
        good = [{"name": "ontology.rule_applied", "payload": {}}]
        self.assertFalse(align_trajectory("C", "q", "t", good, forbid_ref, seed=1)["diverged"])
        bad = good + [{"name": "evaluation.rule_violation", "payload": {}}]
        self.assertTrue(align_trajectory("C", "q", "t", bad, forbid_ref, seed=1)["diverged"])


class CandidateStateMachineTests(unittest.TestCase):
    def _ledger(self, status):
        return InMemoryEvolutionLedger(
            candidates_by_id={"C": {"id": "C", "title": "t", "domains": [], "status": status}})

    def test_legal_and_illegal_transitions(self):
        self.assertTrue(may_candidate_transition("proposed", "aligned"))
        self.assertFalse(may_candidate_transition("gated", "replayed"))
        self.assertFalse(may_candidate_transition("rejected", "gated"))
        ledger = self._ledger("proposed")
        ledger.record_alignment("C", [])
        self.assertEqual(ledger.candidates()[0]["status"], "aligned")
        with self.assertRaises(InvalidEvidence):
            self._ledger("gated").record_replay("C", alignments=[], actual={})

    def test_reader_identity_cannot_write(self):
        ledger = self._ledger("proposed")
        ledger.writer = False
        with self.assertRaises(EvolutionLedgerUnavailable):
            ledger.record_alignment("C", [])


ACTOR_GOV = {"subject": "u_g", "role": "governance_approver", "label": "g"}
ACTOR_OWNER = {"subject": "u_o", "role": "authoritative_owner", "label": "o"}
ACTOR_REL = {"subject": "u_r", "role": "release_manager", "label": "r"}
ACTOR_SEC = {"subject": "u_s", "role": "security_reviewer", "label": "s"}


def seeded_releases():
    return [
        {"id": "R_base", "title": "b", "status": "stable", "revision": 10, "weight_percent": 100,
         "risk_tier": "L1", "baseline_release_id": None, "canary_questions": [], "anchors": {},
         "compatibility": {}, "approvals": [], "decisions": [], "audit": []},
        {"id": "R_can", "title": "c", "status": "gated", "revision": 2, "weight_percent": 0,
         "risk_tier": "L2", "baseline_release_id": "R_base", "canary_questions": ["q_a"], "anchors": {},
         "compatibility": {"all_passed": True}, "approvals": [], "decisions": [], "audit": []},
        {"id": "R_l3", "title": "l3", "status": "gated", "revision": 1, "weight_percent": 0,
         "risk_tier": "L3", "baseline_release_id": "R_base", "canary_questions": [], "anchors": {},
         "compatibility": {"all_passed": True}, "approvals": [], "decisions": [], "audit": []},
    ]


class ReleaseLedgerFlowTests(unittest.TestCase):
    def setUp(self):
        self.ledger = InMemoryReleaseLedger(release_rows=seeded_releases())

    def _decide(self, rid, decision, rev, key, roles, actor=ACTOR_GOV, reason="r"):
        return self.ledger.decide(rid, DecisionRequest(decision=decision, expected_revision=rev, reason=reason),
                                  actor=actor, roles=roles, idempotency_key=key)

    def _rollout(self, rid, weight, rev, key, roles, actor=ACTOR_REL):
        return self.ledger.rollout(rid, RolloutRequest(weight_percent=weight, expected_revision=rev, reason="w"),
                                   actor=actor, roles=roles, idempotency_key=key)

    def test_state_machine_targets(self):
        self.assertEqual(decision_target("gated", "approve"), "approved")
        self.assertEqual(decision_target("canary", "reject"), "rolled_back")
        self.assertIsNone(decision_target("stable", "approve"))
        self.assertEqual(rollout_target("approved", 10), "canary")
        self.assertEqual(rollout_target("approved", 100), "stable")
        self.assertEqual(rollout_target("canary", 0), "rolled_back")
        self.assertIsNone(rollout_target("approved", 0))

    def test_approve_rollout_and_weight_conservation(self):
        row, replayed = self._decide("R_can", "approve", 2, "k1", ["governance_approver"])
        self.assertEqual((row["status"], replayed), ("approved", False))
        row, _ = self._rollout("R_can", 10, 3, "k2", ["release_manager"])
        rows = {item["id"]: item for item in self.ledger.rows()}
        self.assertEqual((row["status"], rows["R_can"]["weight_percent"]), ("canary", 10))
        self.assertEqual(rows["R_base"]["weight_percent"], 90)
        self.assertEqual((rows["R_can"]["revision"], rows["R_base"]["revision"]), (4, 11))
        # 全量：canary→stable、原 stable 退役，守恒和仍为 100。
        self._rollout("R_can", 100, 4, "k3", ["release_manager"])
        rows = {item["id"]: item for item in self.ledger.rows()}
        self.assertEqual((rows["R_can"]["status"], rows["R_base"]["status"]), ("stable", "retired"))
        self.assertEqual(sum(r["weight_percent"] for r in rows.values() if r["status"] in ("stable", "canary")), 100)

    def test_canary_reject_restores_baseline_weight(self):
        self._decide("R_can", "approve", 2, "k1", ["governance_approver"])
        self._rollout("R_can", 10, 3, "k2", ["release_manager"])
        row, _ = self._decide("R_can", "reject", 4, "k4", ["security_reviewer"], actor=ACTOR_SEC)
        rows = {item["id"]: item for item in self.ledger.rows()}
        self.assertEqual((row["status"], row["weight_percent"]), ("rolled_back", 0))
        self.assertEqual(rows["R_base"]["weight_percent"], 100)

    def test_idempotency_and_revision(self):
        self._decide("R_can", "approve", 2, "k1", ["governance_approver"])
        _, replayed = self._decide("R_can", "approve", 2, "k1", ["governance_approver"])
        self.assertTrue(replayed)
        with self.assertRaises(ReleaseConflict):
            self._decide("R_can", "approve", 2, "k1", ["governance_approver"], reason="同键换体必须 409")
        with self.assertRaises(ReleaseConflict):
            self._decide("R_can", "reject", 2, "k9", ["governance_approver"])  # 陈旧修订号

    def test_grants_boundaries(self):
        with self.assertRaises(ReleaseForbidden):
            self._decide("R_can", "approve", 2, "kx", ["release_manager"], actor=ACTOR_REL)
        with self.assertRaises(ReleaseForbidden):
            # L3 只认权威属主：治理审批人越级即 403。
            self._decide("R_l3", "approve", 1, "kx", ["governance_approver"])
        row, _ = self._decide("R_l3", "approve", 1, "ky", ["authoritative_owner"], actor=ACTOR_OWNER)
        self.assertEqual(row["status"], "approved")
        # 安全评审有否决权但没有放行权。
        with self.assertRaises(ReleaseForbidden):
            self._decide("R_can", "approve", 2, "kz", ["security_reviewer"], actor=ACTOR_SEC)
        with self.assertRaises(ReleaseForbidden):
            self._rollout("R_can", 5, 2, "kr", ["governance_approver"], actor=ACTOR_GOV)
        with self.assertRaises(ReleaseConflict):
            self._rollout("R_can", 5, 2, "ks", ["release_manager"])  # gated 起点不允许放量

    def test_allowed_actions_projection(self):
        gated = {"status": "gated", "weight_percent": 0, "risk_tier": "L2"}
        self.assertEqual(allowed_actions(gated, ["governance_approver"]), ["approve", "reject"])
        self.assertEqual(allowed_actions(gated, ["release_manager"]), [])
        self.assertEqual(allowed_actions({"status": "canary", "weight_percent": 10, "risk_tier": "L2"},
                                         ["security_reviewer"]), ["reject"])
        self.assertEqual(allowed_actions({"status": "approved", "weight_percent": 0, "risk_tier": "L2"},
                                         ["release_manager"]), ["rollout"])

    def test_invalid_request_bodies(self):
        with self.assertRaises(Exception):
            RolloutRequest(weight_percent=101, expected_revision=1, reason="x")
        with self.assertRaises(Exception):
            RolloutRequest(weight_percent=10, expected_revision=1, reason="")
        with self.assertRaises(Exception):
            DecisionRequest(decision="approve", expected_revision=1, reason="x", subject="self-declared")


class RoutingTests(unittest.TestCase):
    class Fixed:
        def __init__(self, value):
            self.value = value

        def random(self):
            return self.value

    def rows(self):
        rows = seeded_releases()
        rows[1].update({"status": "canary", "weight_percent": 10})
        return rows

    def test_hit_miss_and_degradation(self):
        rows = self.rows()
        self.assertEqual(pick_canary(rows, "q_a", rng=self.Fixed(0.05))["id"], "R_can")
        self.assertIsNone(pick_canary(rows, "q_a", rng=self.Fixed(0.5)))       # 未命中权重桶
        self.assertIsNone(pick_canary(rows, "q_never_listed", rng=self.Fixed(0.0)))  # 不在灰度题集
        rows[1]["weight_percent"] = 100
        self.assertEqual(pick_canary(rows, "q_a", rng=self.Fixed(0.999))["id"], "R_can")  # 100% 收敛为确定命中
        self.assertIsNone(route_release(object(), "q_a"))  # 账本不可达 → 静默降级为 D01 路径

    def test_non_canary_rows_never_route(self):
        rows = seeded_releases()  # R_can 仍是 gated
        rows[1]["weight_percent"] = 10
        self.assertIsNone(pick_canary(rows, "q_a", rng=self.Fixed(0.0)))


class SeedDocumentTests(unittest.TestCase):
    """版本化种子自身的不变量：随镜像提交的数据必须始终自洽。"""

    @classmethod
    def setUpClass(cls):
        cls.seed = json.loads(Settings.from_env().evolution_seed_file.read_text(encoding="utf-8"))

    def test_structure_and_reports(self):
        self.assertEqual(self.seed["evolution_seed_version"], "evo-v3")
        self.assertEqual(self.seed["gate_thresholds"]["thresholds_version"], "gate-thresholds-evo-v1")
        ids = [row["id"] for row in self.seed["candidates"]]
        self.assertEqual(len(ids), len(set(ids)))
        present = {r["id"] for r in self.seed["paired_reports"]}
        for row in self.seed["candidates"]:
            self.assertTrue(set(row["report_ids"]) <= present, f"{row['id']} 声明了不存在的报告")
        for run in self.seed["gate_runs"]:
            self.assertEqual([item["id"] for item in run["items"]], list(GATE_ITEM_IDS))
            self.assertIn(run["status"], ("pass", "reject"))
            for item in run["items"]:
                self.assertIn(item["status"], ("pass", "fail", "blocked", "not_run"))

    def test_gate_runs_bind_report_digests(self):
        by = {(r.get("candidate_id"), r.get("side"), r.get("set_key")): r for r in self.seed["paired_reports"]}
        for run in self.seed["gate_runs"]:
            measured = run["measured"]
            digests = measured.get("report_digests") or {}
            if run["status"] != "pass":
                continue
            self.assertEqual(sorted(digests), sorted(measured.get("reports_used") or []))
            for key, want in digests.items():
                side, _, set_key = key.partition("/")
                row = by.get((run["candidate_id"], side, set_key)) or by.get((None, side, set_key))
                self.assertIsNotNone(row, f"种子门控引用了不存在的报告 {key}")
                self.assertEqual(want, report_digest(row), f"{run['id']}/{key} 指纹与种子报告不符")

    def test_paired_anchors_and_weight_conservation(self):
        for run in self.seed["gate_runs"]:
            used = run["measured"].get("reports_used")
            if used is not None:
                self.assertIn("baseline/dev", used)
        total = sum(r["weight_percent"] for r in self.seed["releases"] if r["status"] in ("stable", "canary"))
        self.assertEqual(total, 100)

    def test_two_domain_fronts(self):
        pool = self.seed["candidate_pool"]
        self.assertGreaterEqual(len(pareto_front(pool_for_domain(pool, "contract_ops"))), 2)
        self.assertGreaterEqual(len(pareto_front(pool_for_domain(pool, "hr_org"))), 2)

    def test_blind_reports_carry_aggregates_only(self):
        for row in self.seed["paired_reports"]:
            if row["set_key"] == "blind":
                self.assertNotIn("items", row, "盲测报告只允许聚合值，不得携带逐题项")

    def test_detail_projection_is_contract_clean(self):
        ledger = InMemoryEvolutionLedger.from_seed(SeedDocument(raw=self.seed), writer=False)
        detail = projection_for(ledger.candidate("C_evo6_no_gain"))
        self.assertEqual([item.id for item in detail.gates], list(GATE_ITEM_IDS))
        self.assertEqual(detail.actual.status, "seeded-paired-evidence")
        self.assertEqual(detail.release_bundle_id is None, True)
        # 盲测题干在响应结构里没有落点。
        self.assertNotIn("盲测题干", json.dumps(detail.model_dump(), ensure_ascii=False))


class CanaryRunBindingTests(unittest.TestCase):
    """灰度命中的运行整组换绑命中发布：信封、装配与基线路径都只在启动时定一次。

    需要 agentscope（harness 运行面），本地无依赖时跳过、容器验收内执行。
    """

    def _seed_release(self, release_id: str) -> dict:
        from agent_ontology_rsi.evolution_center.ledger import load_evolution_seed

        seed = load_evolution_seed(Settings.from_env())
        return next(row for row in seed.releases if row["id"] == release_id)

    def _collect(self, question_id: str, release: dict | None):
        import asyncio
        import dataclasses

        try:
            from agent_ontology_rsi.harness import RunHarness
            from agent_ontology_rsi.identity import DEMO_IDENTITIES, Identity
            from agent_ontology_rsi.store import build_store
            from agent_ontology_rsi.telemetry import Observability
        except ModuleNotFoundError:
            raise unittest.SkipTest("RunHarness 需要 agentscope（容器内执行）")
        settings = dataclasses.replace(
            Settings.from_env(), store_backend="memory", observability_enabled=False, frame_pacing_ms=0,
        )
        harness = RunHarness(
            settings=settings,
            store=build_store(settings),
            observability=Observability.install(
                enabled=False, endpoint=settings.otel_endpoint, service_name=settings.service_name,
            ),
        )
        # 操作员跑这道口径受限题是迭代 5 的“核验拦截”演示（run_error 是有意的终态）；
        # 灰度绑定要看的是权威属主权限下的完整运行，绑定与锚点随发布整组切换。
        subject, label = DEMO_IDENTITIES["authoritative_owner"]
        identity = Identity(subject, label, "authoritative_owner")
        return asyncio.run(harness.collect(question_id, identity=identity, release=release))

    def test_routed_run_rebinds_to_canary_bundle(self):
        release = self._seed_release("R_iter6")
        result = self._collect("q_d05_hr_headcount", release)
        names = [frame["name"] for frame in result["frames"]]
        self.assertEqual(names[0], "started")
        self.assertEqual(names[-1], "done", "候选锚点不得再按基线发布包做装配校验")
        envelope = result["frames"][0]["data"]["envelope"]
        self.assertEqual(envelope["enterprise.release_bundle_id"], "R_iter6")
        self.assertEqual(envelope["enterprise.harness_version"], "H_iter6")

    def test_baseline_run_keeps_registered_bundle(self):
        result = self._collect("q_d05_hr_headcount", None)
        names = [frame["name"] for frame in result["frames"]]
        self.assertEqual(names[-1], "done")
        envelope = result["frames"][0]["data"]["envelope"]
        self.assertEqual(envelope["enterprise.release_bundle_id"], "R_iter5")
        self.assertEqual(envelope["enterprise.harness_version"], "H_iter5")


class EvidenceBindingTests(unittest.TestCase):
    """T06 补修一：批准与放量必须和门控判定同源，证据一变、放行即被挡。"""

    def setUp(self):
        fresh = {
            "id": "R_bound", "title": "bound", "status": "gated", "revision": 1, "weight_percent": 0,
            "risk_tier": "L2", "candidate_id": "C_b", "baseline_release_id": "R_base",
            "canary_questions": ["q_x"], "anchors": {"release_bundle_id": "R_b6"},
            "compatibility": {"all_passed": True}, "approvals": [], "decisions": [], "audit": [],
            "harness_version": "H_6",
        }
        reports = [
            report("baseline", "dev", harness="H_5"),
            report("candidate", "dev", candidate_id="C_b", harness="H_6"),
            report("candidate", "security", candidate_id="C_b", harness="H_6",
                  aggregate={"security_pass_rate": 1.0}),
        ]
        self.ledger = InMemoryReleaseLedger(
            release_rows=[
                {"id": "R_base", "title": "b", "status": "stable", "revision": 10, "weight_percent": 100,
                 "risk_tier": "L1", "baseline_release_id": None, "canary_questions": [], "anchors": {},
                 "compatibility": {}, "approvals": [], "decisions": [], "audit": [], "harness_version": "H_5"},
                fresh,
            ],
            candidates=[{
                "id": "C_b", "status": "gated", "baseline_harness_version": "H_5",
                "compatibility": {"all_passed": True},
            }],
            gate_runs=[{
                "candidate_id": "C_b", "status": "pass",
                "measured": {
                    "reports_used": [f"{r['side']}/{r['set_key']}" for r in reports],
                    "report_digests": {f"{r['side']}/{r['set_key']}": report_digest(r) for r in reports},
                },
            }],
            reports=reports,
            bundles=[{"release_bundle_id": "R_b6", "harness_version": "H_6"}],
        )
        self.fresh = fresh

    def _approve(self, key="ka", actor=ACTOR_GOV, roles=("governance_approver",), rev=1):
        return self.ledger.decide(
            "R_bound", DecisionRequest(decision="approve", expected_revision=rev, reason="同源批准"),
            actor=actor, roles=list(roles), idempotency_key=key,
        )

    def _raise_traffic(self, weight, key, rev):
        return self.ledger.rollout(
            "R_bound", RolloutRequest(weight_percent=weight, expected_revision=rev, reason="放量"),
            actor=ACTOR_REL, roles=["release_manager"], idempotency_key=key,
        )

    def test_same_source_evidence_approves_then_raises(self):
        row, _ = self._approve()
        self.assertEqual(row["status"], "approved")
        row, _ = self._raise_traffic(10, "k10", 2)
        self.assertEqual((row["status"], row["weight_percent"]), ("canary", 10))

    def test_deleted_report_blocks_approve(self):
        self.ledger.reports = [r for r in self.ledger.reports if r["side"] != "baseline"]
        with self.assertRaises(ReleaseConflict) as ctx:
            self._approve()
        self.assertIn("已缺失", str(ctx.exception))
        # 拒绝/回退不受证据新鲜度阻挡——止血路径常开。
        row, _ = self.ledger.decide(
            "R_bound", DecisionRequest(decision="reject", expected_revision=1, reason="止血"),
            actor=ACTOR_SEC, roles=["security_reviewer"], idempotency_key="kr",
        )
        self.assertEqual(row["status"], "rejected")

    def test_candidate_rejection_or_stale_gate_blocks(self):
        self.ledger.candidates[0]["status"] = "rejected"
        with self.assertRaises(ReleaseConflict):
            self._approve()
        self.ledger.candidates[0]["status"] = "gated"
        self.ledger.gate_runs[0]["status"] = "reject"
        with self.assertRaises(ReleaseConflict):
            self._approve()

    def test_promotion_to_new_baseline_blocks_stale_reports(self):
        # R_base 换代（H_5→H_7）后，旧基线报告不再同源：批准与上调都要被挡。
        self.ledger.release_rows[0]["harness_version"] = "H_7"
        with self.assertRaises(ReleaseConflict) as ctx:
            self._approve()
        self.assertIn("不是当前活跃基线", str(ctx.exception))
        # 按现役基线重跑配对（报告刷新 + 候选声明的基线换代）后恢复放行。
        self.ledger.reports[0]["harness_version"] = "H_7"
        self.ledger.candidates[0]["baseline_harness_version"] = "H_7"
        # 重跑配对必须重新门控：pass 行的指纹随新报告刷新，旧判定不再同源。
        self.ledger.gate_runs[0]["measured"]["report_digests"] = {
            f"{r['side']}/{r['set_key']}": report_digest(r) for r in self.ledger.reports
        }
        row, _ = self._approve("kb")
        self.assertEqual(row["status"], "approved")

    def test_same_id_replaced_report_content_blocks(self):
        # Codex 二轮复现：报告行不删不换 ID，只把 document 内容改掉——旧 pass 不可复用。
        self.ledger.reports[1]["aggregate"] = {"pass_rate": 99.0}
        self.ledger.reports[1]["snapshot_version"] = "D_demo"
        with self.assertRaises(ReleaseConflict) as ctx:
            self._approve()
        self.assertIn("同 ID 报告内容已变更", str(ctx.exception))
        # 按当前证据重新门控（指纹刷新）即恢复放行。
        self.ledger.gate_runs[0]["measured"]["report_digests"] = {
            f"{r['side']}/{r['set_key']}": report_digest(r) for r in self.ledger.reports
        }
        row, _ = self._approve("kb")
        self.assertEqual(row["status"], "approved")
        # 批准后内容再变：上调被挡，降权止血仍常开。
        self._raise_traffic(10, "k10", 2)
        self.ledger.reports[1]["aggregate"] = {"pass_rate": 1.0}
        with self.assertRaises(ReleaseConflict):
            self._raise_traffic(40, "k40", 3)
        row, _ = self._raise_traffic(5, "k5", 3)
        self.assertEqual(row["weight_percent"], 5)

    def test_pass_run_without_digests_fails_closed(self):
        self.ledger.gate_runs[0]["measured"].pop("report_digests")
        with self.assertRaises(ReleaseConflict) as ctx:
            self._approve()
        self.assertIn("未登记报告内容指纹", str(ctx.exception))

    def test_stale_bundle_anchor_blocks(self):
        self.ledger.bundles[0]["harness_version"] = "H_other"
        with self.assertRaises(ReleaseConflict) as ctx:
            self._approve()
        self.assertIn("harness 与发布行不一致", str(ctx.exception))

    def test_traffic_increase_guarded_but_decrease_passes(self):
        self._approve()
        self._raise_traffic(10, "k10", 2)
        self.ledger.reports = []  # 证据塌了
        with self.assertRaises(ReleaseConflict):
            self._raise_traffic(40, "k40", 3)
        row, _ = self._raise_traffic(5, "k5", 3)  # 降权回退放行，且证据被挡的写不回滚修订号
        self.assertEqual((row["status"], row["weight_percent"]), ("canary", 5))
        row, _ = self._raise_traffic(0, "k0", 4)
        self.assertEqual((row["status"], row["weight_percent"]), ("rolled_back", 0))
        self.assertEqual(self.ledger.rows()[0]["weight_percent"], 100)

    def test_replay_requires_same_actor(self):
        self._approve(key="kx", actor=ACTOR_GOV)
        # 同身份同体重放：合法，返回既有结果。
        row, replayed = self._approve(key="kx", actor=ACTOR_GOV)
        self.assertTrue(replayed)
        self.assertEqual(row["status"], "approved")
        # 异身份重放同一 Idempotency-Key：403，且不泄漏任何有效结果。
        with self.assertRaises(ReleaseForbidden):
            self._approve(key="kx", actor=ACTOR_REL, roles=["release_manager"])


class TenantIdentityTests(unittest.TestCase):
    """T06 补修四：租户归属由服务端角色映射判定，且与运行面 role_scopes 同口径。"""

    def test_role_tenants_cover_harness_scopes(self):
        from agent_ontology_rsi.identity import DEMO_ROLE_TENANTS

        harness = json.loads((Settings.from_env().evolution_seed_file.parent / "harness-v1.json").read_text(encoding="utf-8"))
        for scope in harness["role_scopes"]:
            role = str(scope["role"])
            self.assertIn(role, DEMO_ROLE_TENANTS, f"运行面角色 {role} 缺服务端租户映射")
            self.assertEqual(DEMO_ROLE_TENANTS[role], str(scope["tenant"]))

    def test_identity_tenant_is_server_assigned(self):
        from agent_ontology_rsi.identity import Identity

        self.assertEqual(Identity("u", "t", "tenant_b_operator").tenant, "T_BRIDGE")
        self.assertEqual(Identity("u", "t", "release_manager").tenant, "T_ACME")
        self.assertEqual(Identity("u", "t", "unknown_role").tenant, "")


class RoutingEffectiveStableTests(unittest.TestCase):
    """T06 补修三：灰度桶未命中时的生效全量——注册题不再静默服务退役基线。"""

    class Fixed:
        def __init__(self, value):
            self.value = value

        def random(self):
            return self.value

    def rows(self):
        rows = seeded_releases()
        rows[0].update({"status": "retired", "weight_percent": 0})
        rows[1].update({"status": "stable", "weight_percent": 100, "canary_questions": ["q_a"],
                        "anchors": {"release_bundle_id": "R_can"}})
        return rows

    def test_retired_baseline_is_not_served_after_promotion(self):
        rows = self.rows()
        hit = pick_effective_stable(rows, "q_a", serving_bundle="R_base")
        self.assertEqual(hit["id"], "R_can")
        self.assertIsNone(pick_effective_stable(rows, "q_unlisted", serving_bundle="R_base"))
        # 登记锚点与稳定锚点本就同源 → 不动既有 D01 信封。
        self.assertIsNone(pick_effective_stable(rows, "q_a", serving_bundle="R_can"))

    def test_route_release_stable_swap_and_canary_precedence(self):
        rows = self.rows()

        class Ledger:
            def rows(self):
                return rows

        # 100% 生效全量：桶值无论大小都应换绑到生效发布。
        for value in (0.0, 0.5, 0.999):
            routed = route_release(Ledger(), "q_a", rng=self.Fixed(value), serving_bundle="R_base")
            self.assertEqual(routed["id"], "R_can")
        self.assertIsNone(route_release(Ledger(), "q_a", rng=self.Fixed(0.5), serving_bundle="R_can"))
        # 灰度桶命中优先于生效全量：命中的是灰度行本身。
        rows[1].update({"status": "canary", "weight_percent": 30})
        rows.append({"id": "R_base2", "title": "s", "status": "stable", "revision": 3, "weight_percent": 70,
                     "risk_tier": "L1", "baseline_release_id": None, "canary_questions": ["q_a"],
                     "anchors": {"release_bundle_id": "R_base2"}, "compatibility": {}, "approvals": [],
                     "decisions": [], "audit": []})
        hit = route_release(Ledger(), "q_a", rng=self.Fixed(0.1), serving_bundle="R_base")
        self.assertEqual(hit["id"], "R_can")


class GateHardeningTests(unittest.TestCase):
    """T06 补修一（门控侧）：两侧同缺锚点/无配对/聚合不可溯源一律 blocked。"""

    def test_both_sides_missing_anchors_blocked(self):
        stripped = lambda row: {k: v for k, v in row.items() if k not in ANCHOR}  # noqa: E731
        rows = [stripped(r) if r["set_key"] == "dev" else r for r in base_side() + cand_side()]
        outcome = evaluate(reports=rows)
        self.assertEqual(outcome.status, "reject")
        self.assertTrue(all(row["status"] == "blocked" for row in outcome.items))
        self.assertIn("锚点两侧必须齐备", "；".join(outcome.measured["blocking"]))

    def test_core_without_pair_overlap_blocked(self):
        base = report("baseline", "core", harness="H_base",
                      items=[{"question_id": "ev6-core-a", "seed": 1, "passed": True,
                              "duration_ms": 100, "token_cost": 10.0, "cluster": "core_caliber"}],
                      aggregate={"pass_rate": 100.0, "core_business_rule_pass_rate": 1.0, "new_critical_errors": 0})
        cand = report("candidate", "core", candidate_id="C_t", harness="H_cand",
                      items=[{"question_id": "ev6-core-b", "seed": 1, "passed": True,
                              "duration_ms": 100, "token_cost": 10.0, "cluster": "core_caliber"}],
                      aggregate={"pass_rate": 100.0, "core_business_rule_pass_rate": 1.0, "new_critical_errors": 0})
        rows = [base, cand] + [r for r in base_side() + cand_side() if r["set_key"] not in ("core",)]
        outcome = evaluate(reports=rows)
        self.assertIn("没有共同配对", "；".join(outcome.measured["blocking"]))

    def test_aggregate_without_batch_or_count_blocked(self):
        rows = base_side() + cand_side()
        for row in rows:
            if row["set_key"] == "blind":
                row.pop("eval_batch_id", None)
                row["aggregate"].pop("item_count", None)
        outcome = evaluate(reports=rows)
        blocking = "；".join(outcome.measured["blocking"])
        self.assertIn("eval_batch_id", blocking)
        self.assertIn("item_count", blocking)

    def test_stale_active_baseline_blocked(self):
        rows = base_side() + cand_side()
        inputs = GateInputs(
            candidate=CANDIDATE, reports=rows, thresholds=THRESHOLDS, asset_texts={},
            compatibility={"all_passed": True},
            active_baseline={"release_id": "R_new", "harness_version": "H_newer"},
        )
        outcome = DeterministicReleaseGate(THRESHOLDS).evaluate(inputs)
        self.assertIn("不是当前活跃基线", "；".join(outcome.measured["blocking"]))

    def test_live_replay_overrides_declared_checks(self):
        candidate = dict(CANDIDATE)
        candidate["non_regression_deltas"] = {"contract_ops": 0.0}
        candidate["prediction"] = {"target_clusters": ["target"], "non_regression_domains": ["contract_ops"]}
        live = {"status": "live-replay-verified", "prediction_checks": [{
            "key": "non_regression:contract_ops", "predicted": ">= -1.0 pp",
            "measured": -4.0, "met": False,
        }]}
        outcome = DeterministicReleaseGate(THRESHOLDS).evaluate(GateInputs(
            candidate=candidate, reports=base_side() + cand_side(), thresholds=THRESHOLDS,
            asset_texts={}, compatibility={"all_passed": True}, live_replay=live,
        ))
        check = next(row for row in outcome.prediction_checks if row["key"] == "non_regression:contract_ops")
        self.assertEqual((check["source"], check["met"]), ("live-replay", False))
        # 实况证伪域内不退化即整体 reject——声明值不再说了算。
        self.assertEqual(outcome.status, "reject")


    def test_gate_rows_emit_content_digests_and_live_refs(self):
        outcome = evaluate()
        digests = outcome.measured["report_digests"]
        self.assertEqual(sorted(digests), sorted(outcome.measured["reports_used"]))
        pool = base_side() + cand_side()
        for key, want in digests.items():
            side, _, set_key = key.partition("/")
            row = next(r for r in pool if r["side"] == side and r["set_key"] == set_key)
            self.assertEqual(want, report_digest(row))
        live = {"status": "live-replay-verified", "prediction_checks": [],
                "live_replay": {"batch_id": "live-batch-1",
                                "release_report_ids": ["rep_live_a", "rep_live_b"],
                                "declared_snapshot": "D_iter5"}}
        second = DeterministicReleaseGate(THRESHOLDS).evaluate(GateInputs(
            candidate=CANDIDATE, reports=pool, thresholds=THRESHOLDS,
            asset_texts={}, compatibility={"all_passed": True}, live_replay=live,
        ))
        self.assertEqual(second.measured["live_release_reports"], {
            "batch_id": "live-batch-1", "report_ids": ["rep_live_a", "rep_live_b"],
            "declared_snapshot": "D_iter5",
        })


class ReplaySnapshotBindingTests(unittest.TestCase):
    """T06 二轮阻塞 2：实况重跑必须绑定声明的只读快照，而不是活表口径。"""

    def setUp(self):
        try:
            import agent_ontology_rsi.evolution_center.replay  # noqa: F401
        except ModuleNotFoundError:  # 本地缺 agentscope 时跳过，容器内必跑
            raise unittest.SkipTest("replay 运行面需要 agentscope（容器内执行）")

    def _side(self, snapshot: str):
        from agent_ontology_rsi.evolution_center.replay import ReplaySide

        return ReplaySide(
            question_id="q_d05_caliber_fix", trace_id="t-1", duration_ms=12, answer="", error=None,
            events=[{"name": "semantic"}],
            envelope={
                "enterprise.data_snapshot": snapshot,
                "enterprise.evaluation_version": "E_demo",
                "enterprise.model_version": "M_demo",
                "enterprise.harness_version": "H_iter6",
            },
        )

    def test_missing_declared_snapshot_fails_understandably(self):
        from agent_ontology_rsi.evolution_center.replay import _declared_snapshot

        with self.assertRaises(InvalidEvidence) as ctx:
            _declared_snapshot({"id": "C_x", "release": {"anchors": {}}})
        self.assertIn("data_snapshot", str(ctx.exception))

    def test_envelope_snapshot_must_equal_declared(self):
        from agent_ontology_rsi.evolution_center.replay import _side_anchors

        with self.assertRaises(InvalidEvidence) as ctx:
            _side_anchors([self._side("D_demo")], "D_iter5")
        self.assertIn("只读快照", str(ctx.exception))
        self.assertEqual(_side_anchors([self._side("D_iter5")], "D_iter5")["snapshot_version"], "D_iter5")

    def test_store_facade_pins_business_reads_to_declared_snapshot(self):
        from agent_ontology_rsi.evolution_center.replay import SnapshotBoundStore

        class Base:
            def __init__(self) -> None:
                self.calls: list[Any] = []

            def frozen_contract_metric(self, snapshot, region, year, caliber):
                self.calls.append(("contract", snapshot))
                return {"amount_wan": "2450.00", "contract_count": 6}

            def frozen_headcount_metric(self, snapshot, unit, period, caliber):
                self.calls.append(("headcount", snapshot))
                return {"headcount": 42, "fact_count": 3, "departments": ["研发"]}

            def org_unit(self, name):
                self.calls.append(("org", None))
                return {"name": name}

        base = Base()
        bound = SnapshotBoundStore(base, "D_iter5")
        self.assertEqual(bound.contract_metric("华东", 2026, "signed")["amount_wan"], "2450.00")
        self.assertEqual(bound.headcount_metric("研发", "2026-11", "active")["headcount"], 42)
        self.assertEqual(bound.org_unit("研发")["name"], "研发")  # 非业务事实透传原 store
        self.assertEqual(base.calls, [("contract", "D_iter5"), ("headcount", "D_iter5"), ("org", None)])

    def test_inmemory_frozen_reads_mirror_seed_state(self):
        store = InMemoryStore()
        live = store.contract_metric("华东", 2026, "signed")
        self.assertEqual(store.frozen_contract_metric("D_iter5", "华东", 2026, "signed"), live)
        self.assertEqual(
            store.frozen_headcount_metric("D_iter5", "研发", "2026-11", "active"),
            store.headcount_metric("研发", "2026-11", "active"),
        )


class SeedTraceabilityTests(unittest.TestCase):
    """evo-v3 种子的聚合证据必须自带批次与题量（实况可溯源口径）。"""

    @classmethod
    def setUpClass(cls):
        cls.seed = json.loads(Settings.from_env().evolution_seed_file.read_text(encoding="utf-8"))

    def test_blind_and_security_reports_are_traceable(self):
        for row in self.seed["paired_reports"]:
            if row["set_key"] in ("blind", "security"):
                self.assertTrue(str(row.get("eval_batch_id") or ""), f"{row['id']} 缺评测批次号")
                self.assertGreater(int((row.get("aggregate") or {}).get("item_count") or 0), 0,
                                   f"{row['id']} 缺题量")


class ReplayMatrixShapeTests(unittest.TestCase):
    """T06 补修二（离线侧结构）：实况矩阵两域齐备且与种子题集同源登记。"""

    def test_matrix_covers_two_domains_on_registered_questions(self):
        try:
            from agent_ontology_rsi.evolution_center.replay import LIVE_MATRIX
        except ModuleNotFoundError:
            raise unittest.SkipTest("replay 运行面需要 agentscope（容器内执行）")

        harness = json.loads((Settings.from_env().evolution_seed_file.parent / "harness-v1.json").read_text(encoding="utf-8"))
        rows = {q["id"]: q for q in harness["questions"]}
        domains = set()
        for entry in LIVE_MATRIX:
            question = rows[entry["question_id"]]
            self.assertEqual(question["bundle_id"], "R_iter5", "实况矩阵必须绑定活跃基线发布包的题")
            domains.add(entry["domain"])
        self.assertEqual(domains, {"contract_ops", "hr_org"})

    def test_memory_ledger_reports_bump_after_release_rows(self):
        from agent_ontology_rsi.evolution_center.ledger import SeedDocument as SD

        seed = SD(raw=json.loads(Settings.from_env().evolution_seed_file.read_text(encoding="utf-8")))
        ledger = InMemoryEvolutionLedger.from_seed(seed, writer=True)
        before = len(ledger.candidate("C_evo6_missing_blind")["report_ids"])
        ledger.record_report({"id": "rep_live_C_evo6_missing_blind_candidate_release",
                              "candidate_id": "C_evo6_missing_blind", "side": "candidate", "set_key": "release",
                              "eval_batch_id": "live-C_evo6_missing_blind-20261211",
                              "snapshot_version": "D_iter5", "dataset_version": "E_demo",
                              "model_version": "M_demo", "harness_version": "H_iter6", "seeds": [20261211],
                              "items": [], "aggregate": {"pass_rate": 100.0, "item_count": 3}})
        after = ledger.candidate("C_evo6_missing_blind")["report_ids"]
        self.assertEqual(len(after), before + 1)
        self.assertIn("rep_live_C_evo6_missing_blind_candidate_release", after)


class _StubRows:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows

    def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[Any]:
        return list(self._rows)


class _FrozenStub:
    """按 (快照, 投影表) 回放指纹/行数读数，并按序记下每一条落到库上的写语句。"""

    def __init__(self, *, snapshots: list[str], frozen=None, manifest=None, live=None) -> None:
        self.snapshots = snapshots
        self.frozen = dict(frozen or {})
        self.manifest = dict(manifest or {})
        self.live = dict(live or {})
        self.writes: list[str] = []

    def execute(self, sql: str, params: Any = None) -> _StubRows:
        text = " ".join(sql.split())
        if text.startswith("SELECT DISTINCT data_snapshot"):
            return _StubRows([{"data_snapshot": item} for item in self.snapshots])
        if text.startswith("SELECT content_digest, row_count FROM frozen.snapshot_manifest"):
            registered = self.manifest.get((params["snapshot"], params["table"]))
            return _StubRows([{"content_digest": registered[0], "row_count": registered[1]}] if registered else [])
        if text.startswith("SELECT coalesce(md5"):
            table = re.search(r"FROM ([\w.]+) t", text).group(1)
            if "WHERE data_snapshot" in text:
                digest, total = self.frozen.get((params["snapshot"], table), ("", 0))
            else:
                digest, total = self.live.get(table, ("", 0))
            return _StubRows([{"digest": digest, "total": total}])
        match = re.match(r"DELETE FROM ([\w.]+) WHERE data_snapshot", text)
        if match:
            self.writes.append(text)
            self.frozen.pop((params["snapshot"], match.group(1)), None)
            return _StubRows([])
        match = re.match(r"INSERT INTO ([\w.]+) SELECT .* FROM ([\w.]+) s", text)
        if match:
            self.writes.append(text)
            self.frozen[(params["snapshot"], match.group(1))] = self.live.get(match.group(2), ("", 0))
            return _StubRows([])
        if text.startswith("INSERT INTO frozen.snapshot_manifest"):
            self.writes.append(text)
            self.manifest[(params["snapshot"], params["table"])] = (params["digest"], params["total"])
            return _StubRows([])
        raise AssertionError(f"unexpected statement: {text[:90]}")


CONTRACTS = "frozen.demo_contract"
HEADCOUNT = "frozen.headcount_fact"
SEALED = {
    ("D_iter5", CONTRACTS): ("c-2450", 9),
    ("D_iter5", HEADCOUNT): ("h-sealed", 8),
}
REGISTERED = dict(SEALED)
LIVE = {"app.demo_contract": ("c-2450", 9), "harness.headcount_fact": ("h-sealed", 8)}


class FrozenSnapshotLifecycleTests(unittest.TestCase):
    """T06 三轮阻塞 1 + 四轮补修：同 ID 冻结投影不可变，丢失只按登记内容原样恢复。"""

    def setUp(self):
        from agent_ontology_rsi.evolution_center.bootstrap import FROZEN_TABLES

        self.tables = dict(FROZEN_TABLES)

    def test_action_matrix(self):
        from agent_ontology_rsi.evolution_center.bootstrap import _frozen_action

        keep = {"manifest_digest": "x", "manifest_count": 9, "frozen_digest": "x", "frozen_count": 9,
                "live_digest": "x", "live_count": 9}
        self.assertEqual(_frozen_action(keep), ("keep", []))
        drifted = dict(keep, live_digest="y", live_count=10)
        self.assertEqual(_frozen_action(drifted), ("keep", ["drift"]))
        tampered = dict(keep, frozen_digest="z", live_digest="z", live_count=9)
        self.assertEqual(_frozen_action(tampered), ("keep", ["conflict"]))
        # 冻结行被直改而活表已走远：两条附记同时出现，仍不触发改写。
        self.assertEqual(_frozen_action(dict(keep, frozen_digest="z")), ("keep", ["conflict", "drift"]))
        # 投影丢失 + 活表与登记一致 → 原样恢复；指纹或行数任一对不上 → 只报告，不重用同 ID。
        lost = dict(keep, frozen_digest="", frozen_count=0)
        self.assertEqual(_frozen_action(lost), ("restore", []))
        self.assertEqual(_frozen_action(dict(lost, live_digest="y")), ("unrecovered", ["content_mismatch"]))
        self.assertEqual(_frozen_action(dict(lost, live_count=8)), ("unrecovered", ["content_mismatch"]))
        self.assertEqual(_frozen_action(dict(keep, manifest_digest=None, manifest_count=None,
                                             frozen_digest="", frozen_count=0)), ("freeze", []))
        self.assertEqual(_frozen_action(dict(keep, manifest_digest=None, manifest_count=None)), ("adopt", []))

    def _stats(self, stub: _FrozenStub) -> dict[str, Any]:
        from agent_ontology_rsi.evolution_center.bootstrap import _materialize_frozen

        return _materialize_frozen(stub)

    def test_registered_snapshot_is_never_rewritten_even_when_live_drifts(self):
        stub = _FrozenStub(
            snapshots=["D_iter5"], frozen=SEALED, manifest=REGISTERED,
            live={"app.demo_contract": ("c-2500", 9), "harness.headcount_fact": ("h-sealed", 8)},
        )
        stats = self._stats(stub)
        self.assertEqual((stats["kept"], stats["materialized"], stats["restored"]), (2, 0, 0))
        self.assertEqual((stats["conflicts"], stats["drift"]), (0, 1))
        # 三轮复现的缺陷正是这里：常规引导把同 ID 投影整段重写成活表新值。
        self.assertEqual(stub.writes, [])

    def test_tampered_frozen_rows_report_conflict_without_self_heal(self):
        stub = _FrozenStub(
            snapshots=["D_iter5"],
            frozen={("D_iter5", CONTRACTS): ("c-tampered", 9), ("D_iter5", HEADCOUNT): ("h-sealed", 8)},
            manifest=REGISTERED, live=LIVE,
        )
        stats = self._stats(stub)
        self.assertEqual(stats["conflicts"], 1)
        self.assertIn("D_iter5/frozen.demo_contract", stats["conflict_detail"])
        self.assertEqual(stats["drift"], 1)  # 篡改后的投影与活表也对不上：两条附记并存，仍不触发改写
        self.assertEqual(stub.writes, [])  # 不自愈：留指纹差给审计，引导不改写

    def test_lost_projection_with_drifted_live_is_reported_not_reused(self):
        """四轮阻塞：活表已 +50 万时，丢失的投影不得以同一快照 ID 重冻成新内容。"""
        stub = _FrozenStub(
            snapshots=["D_iter5"], frozen={}, manifest=REGISTERED,
            live={"app.demo_contract": ("c-2500", 9), "harness.headcount_fact": ("h-sealed", 8)},
        )
        before = dict(stub.manifest)
        stats = self._stats(stub)
        self.assertEqual((stats["unrecovered"], stats["restored"], stats["materialized"]), (1, 1, 0))
        self.assertEqual(stats["content_mismatch"], 1)
        self.assertEqual(stats["unrecovered_detail"], ["D_iter5/frozen.demo_contract"])
        self.assertEqual(stub.frozen[("D_iter5", HEADCOUNT)], ("h-sealed", 8))  # 相符的那张表照常恢复
        self.assertNotIn(("D_iter5", CONTRACTS), stub.frozen)  # 不符的那张保持缺行，复验继续被拦着
        self.assertFalse([w for w in stub.writes if CONTRACTS in w])
        self.assertEqual(stub.manifest, before)  # 原登记一字不改

    def test_lost_projection_restores_from_matching_content_once(self):
        stub = _FrozenStub(snapshots=["D_iter5"], frozen={}, manifest=REGISTERED, live=LIVE)
        stats = self._stats(stub)
        self.assertEqual((stats["restored"], stats["unrecovered"], stats["materialized"]), (2, 0, 0))
        self.assertEqual(stub.frozen[("D_iter5", CONTRACTS)], ("c-2450", 9))
        # 恢复只重灌投影：登记身份（指纹/行数/时间）不被重写
        self.assertFalse([w for w in stub.writes if "snapshot_manifest" in w])
        restored_writes = len(stub.writes)
        again = self._stats(stub)
        self.assertEqual((again["kept"], again["restored"], again["unrecovered"]), (2, 0, 0))
        self.assertEqual(len(stub.writes), restored_writes)  # 恢复一次即收敛

    def test_empty_volume_freezes_and_registers_fingerprints(self):
        stub = _FrozenStub(snapshots=["D_iter5"], live=LIVE)
        stats = self._stats(stub)
        self.assertEqual(stats["materialized"], 2)
        self.assertEqual(set(stub.manifest), {("D_iter5", CONTRACTS), ("D_iter5", HEADCOUNT)})
        self.assertEqual(stub.frozen[("D_iter5", CONTRACTS)], ("c-2450", 9))

    def test_rows_without_manifest_are_adopted_not_rewritten(self):
        stub = _FrozenStub(snapshots=["D_iter5"], frozen=SEALED, live=LIVE)
        stats = self._stats(stub)
        self.assertEqual((stats["kept"], stats["materialized"], stats["restored"]), (2, 0, 0))
        self.assertEqual(stub.frozen[("D_iter5", CONTRACTS)], ("c-2450", 9))
        self.assertEqual(set(stub.manifest), {("D_iter5", CONTRACTS), ("D_iter5", HEADCOUNT)})
        self.assertFalse([w for w in stub.writes if w.startswith(("DELETE FROM frozen", "INSERT INTO frozen.demo", "INSERT INTO frozen.headcount"))])

    def test_new_snapshot_id_freezes_without_touching_the_old_one(self):
        stub = _FrozenStub(
            snapshots=["D_iter5", "D_iter9"], frozen=SEALED, manifest=REGISTERED,
            live={"app.demo_contract": ("c-2500", 9), "harness.headcount_fact": ("h-sealed", 8)},
        )
        stats = self._stats(stub)
        self.assertEqual(stats["materialized"], 2)  # 只有新登记的快照会被首冻
        self.assertEqual(stats["kept"], 2)
        self.assertEqual(set(stub.frozen), {("D_iter5", CONTRACTS), ("D_iter5", HEADCOUNT), ("D_iter9", CONTRACTS), ("D_iter9", HEADCOUNT)})
        self.assertEqual(stub.frozen[("D_iter5", CONTRACTS)], ("c-2450", 9))
        self.assertFalse([w for w in stub.writes if "%(snapshot)s = 'D_iter5'" in w or ("D_iter5" in w and w.startswith("DELETE"))])


class OfflineWriterCredentialTests(unittest.TestCase):
    """T06 三轮阻塞 2：离线演化写凭据只经 env 注入一次性进程，在线身份造不出这条连接。"""

    def _settings(self, **overrides: Any) -> Settings:
        base = replace(
            Settings.from_env(),
            database_url="postgresql://demo_app:demo_app@db:5432/ontology_demo",
            app_database_url="postgresql://demo_app:demo_app@db:5432/ontology_demo",
            store_backend="postgres",
            release_database_url="postgresql://demo_release:demo_release@db:5432/ontology_demo",
            evolution_database_url="",
        )
        return replace(base, **overrides)

    def test_env_only_credential_with_no_code_default(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(Settings.from_env().evolution_database_url, "")
        with mock.patch.dict(os.environ, {"ONTOLOGY_EVOLUTION_DATABASE_URL": "postgresql://demo_evolution:e@db:5432/ontology_demo"}, clear=True):
            self.assertIn("demo_evolution", Settings.from_env().evolution_database_url)

    def test_writer_ledger_refuses_without_the_offline_dsn(self):
        from agent_ontology_rsi.evolution_center.ledger import make_ledger

        with self.assertRaises(EvolutionLedgerUnavailable) as ctx:
            make_ledger(self._settings(), writer=True)
        self.assertIn("ONTOLOGY_EVOLUTION_DATABASE_URL", str(ctx.exception))

    def test_writer_ledger_uses_the_offline_dsn_and_reader_uses_release(self):
        from agent_ontology_rsi.evolution_center.ledger import PostgresEvolutionLedger, make_ledger

        offline = self._settings(evolution_database_url="postgresql://demo_evolution:e@db:5432/ontology_demo")
        self.assertEqual(make_ledger(offline, writer=True).dsn, "postgresql://demo_evolution:e@db:5432/ontology_demo")
        reader = make_ledger(self._settings(), writer=False)
        self.assertIsInstance(reader, PostgresEvolutionLedger)
        self.assertFalse(reader.writer)
        self.assertEqual(reader.dsn, "postgresql://demo_release:demo_release@db:5432/ontology_demo")

    def test_experience_writer_does_not_fall_back_to_files_under_postgres(self):
        from agent_ontology_rsi.experience_center.repository import ExperienceStoreUnavailable, make_store

        with self.assertRaises(ExperienceStoreUnavailable):
            make_store(self._settings(), writer=True)
        self.assertEqual(make_store(self._settings())._dsn, "postgresql://demo_app:demo_app@db:5432/ontology_demo")

    def test_catalog_probe_reads_privileges_by_relation_oid(self):
        """目录回退必须走 OID 重载：按名字解析 regclass 会卡在调用方的 schema USAGE 上。"""
        from agent_ontology_rsi.evaluation.ledger import _catalog_probes

        seen: list[Any] = []

        class Res:
            def __init__(self, value: bool) -> None:
                self._value = value

            def fetchone(self) -> tuple[bool]:
                return (self._value,)

        class Conn:
            def execute(self, sql: str, params: Any = None) -> Res:
                seen.append((" ".join(sql.split()), params))
                return Res(params["privilege"] == "SELECT" and params["name"] == "eval_metric_baseline")

        probes = _catalog_probes(Conn(), "demo_evolution")
        self.assertTrue(seen)
        self.assertTrue(all("c.oid" in sql and "pg_class" in sql for sql, _ in seen))
        self.assertEqual(probes["app.eval_metric_baseline"], "READABLE")
        self.assertTrue(str(probes["app.evaluation_run"]).startswith("DENIED"), probes["app.evaluation_run"])
        self.assertTrue(str(probes["update_run_status"]).startswith("DENIED"), probes["update_run_status"])
        self.assertTrue(str(probes["rewrite_eval_freeze_window"]).startswith("DENIED"), probes["rewrite_eval_freeze_window"])


if __name__ == "__main__":
    unittest.main()
