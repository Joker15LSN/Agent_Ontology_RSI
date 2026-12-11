"""迭代 6 后端面的回归测试：双层门控边界、GEPA 前沿、对齐偏离、状态机、
幂等权重与灰度路由——全部走与容器同一套共享契约，不依赖 PostgreSQL。

断言刻意贴着规格的数值边界（≥5pp、CI 下界 >0、≤1pp、≤1.10x、≤1.25x、
100%/0 个/零泄漏）：边界值本身必须 pass，越界一侧必须翻为 fail。
"""

from __future__ import annotations

import json
import unittest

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
from agent_ontology_rsi.release_center.grants import allowed_actions
from agent_ontology_rsi.release_center.ledger import InMemoryReleaseLedger
from agent_ontology_rsi.release_center.routing import pick_canary, route_release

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
        self.assertEqual(self.seed["evolution_seed_version"], "evo-v1")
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


if __name__ == "__main__":
    unittest.main()
