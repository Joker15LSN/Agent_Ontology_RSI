"""迭代 7 后端面的回归测试：效应代数、配对统计、齐套拒绝、证据绑定与接口边界。

断言贴着规格的数值边界：恒等式残差必须为 0、Bootstrap 重采样次数与单位必须如实登记、
McNemar 在 5/6 条不一致对两侧跨过 0.05、交互项 -2.00pp 放行而 -2.01pp 阻断。
四格真跑（要过内核，分钟级）由 ``counterfactual-verify`` 承担；本文件只跑**不需要执行**
就能证伪的部分，保证 `python -m unittest` 秒级完成且无 PostgreSQL 依赖。
"""

from __future__ import annotations

import dataclasses
import unittest
from typing import Any, Mapping, Sequence

from fastapi.testclient import TestClient
from pydantic import ValidationError

from agent_ontology_rsi.api import app
from agent_ontology_rsi.counterfactual.contracts import (
    BOOTSTRAP_RESAMPLES,
    CELLS,
    CI_METHOD,
    CI_UNIT,
    CONFLICT_BLOCK_PP,
    CaseUnavailable,
    CounterfactualRunRequest,
    EFFECT_KEYS,
    InvalidMatrix,
    LedgerUnavailable,
    RunConflict,
    projection_for,
)
from agent_ontology_rsi.counterfactual.engine import detail_for
from agent_ontology_rsi.counterfactual.joint import (
    JOINT_CONTRACT_VERSION,
    build_joint_evidence,
    joint_verdict,
    stable_baseline,
    verify_joint_evidence,
)
from agent_ontology_rsi.counterfactual.ledger import (
    PUBLIC_CASE_FIELDS,
    InMemoryCounterfactualLedger,
    load_counterfactual_seed,
    public_case_row,
)
from agent_ontology_rsi.counterfactual.matrix import CELL_AXES, validate_matrix
from agent_ontology_rsi.counterfactual.statistics import (
    decompose,
    effect_intervals,
    mcnemar_exact,
    mcnemar_from_pairs,
    paired_ci,
)
from agent_ontology_rsi.evolution_center.contracts import GateThresholds
from agent_ontology_rsi.evolution_center.gate import DeterministicReleaseGate, GateInputs
from agent_ontology_rsi.identity import mint
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.store import build_store

SEEDS = [101, 202, 303]


def synthetic_case(*, questions: int = 3) -> dict[str, Any]:
    """一份与种子同形的最小案例：只含 validate_matrix 需要声明的题面 id 与轴取值。"""
    return {
        "id": "CF-test",
        "preset_kind": "ontology",
        "questions": [{"id": f"q{i}", "base_question_id": f"b{i}"} for i in range(questions)],
    }


def synthetic_cells(
    *,
    questions: int = 3,
    seeds: list[int] | None = None,
    passes: Mapping[str, Sequence[int]] | None = None,
) -> dict[str, dict[str, Any]]:
    """四格齐套证据：跨格锚点一致，harness 按声明在 H0/H1 之间分叉。

    ``passes`` 按格指定**通过的题目下标**（缺省全过），用来造出逐题差值有波动的样本。
    """
    values = {
        "A": ("H0", "harness-v1"),
        "B": ("H0", "harness-v1"),
        "C": ("H1", "harness-v2"),
        "D": ("H1", "harness-v2"),
    }
    cells: dict[str, dict[str, Any]] = {}
    for cell in CELLS:
        ontology, harness = CELL_AXES[cell]["ontology"], values[cell][1]
        passed_ids = set(range(questions)) if passes is None else set(passes.get(cell, ()))
        cells[cell] = {
            "axes": {"ontology": ontology, "harness": values[cell][0]},
            "seeds": list(seeds or SEEDS),
            "items": [
                {
                    "question_id": f"q{i}",
                    "seed": int(seed),
                    "terminal": "verified" if i in passed_ids else "failed",
                    "passed": i in passed_ids,
                    "envelope": {
                        "enterprise.data_snapshot": "D_iter5",
                        "enterprise.evaluation_version": "E_iter5",
                        "enterprise.model_version": "M_iter5",
                        "enterprise.harness_version": harness,
                    },
                }
                for i in range(questions)
                for seed in (seeds or SEEDS)
            ],
        }
    return cells


def items_by_cell(cells: Mapping[str, Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    return {cell: [dict(row) for row in row_block["items"]] for cell, row_block in cells.items()}


class EffectAlgebraTests(unittest.TestCase):
    def test_identity_holds_for_known_quadruple(self) -> None:
        block = decompose({"A": 0.0, "B": 100.0, "C": 0.0, "D": 100.0})
        self.assertEqual(block["ontology_pp"], 100.0)
        self.assertEqual(block["harness_pp"], 0.0)
        self.assertEqual(block["interaction_pp"], 0.0)
        self.assertEqual(block["total_pp"], 100.0)
        self.assertEqual(block["residual_pp"], 0.0)
        self.assertTrue(block["verified"])
        self.assertEqual(block["unit"], CI_UNIT)

    def test_negative_coupling_keeps_residual_zero(self) -> None:
        # 本体单点 +66.67pp、Harness 单点 0，但合起来只有 +16.67pp：耦合把增益吃掉 50pp。
        block = decompose({"A": 0.0, "B": 66.6667, "C": 0.0, "D": 16.6667})
        self.assertAlmostEqual(block["interaction_pp"], -50.0, places=3)
        self.assertLessEqual(abs(block["residual_pp"]), 1e-6)
        self.assertTrue(block["verified"])

    def test_decomposition_is_additive_over_arbitrary_scores(self) -> None:
        for a, b, c, d in ((10, 30, 25, 60), (0, 0, 0, 0), (99.9, 12.5, 44.4, 88.8), (50, 50, 50, 20)):
            block = decompose({"A": a, "B": b, "C": c, "D": d})
            with self.subTest(scores=(a, b, c, d)):
                self.assertAlmostEqual(
                    block["ontology_pp"] + block["harness_pp"] + block["interaction_pp"],
                    block["total_pp"],
                    places=4,
                )


class PairedStatisticsTests(unittest.TestCase):
    def test_bootstrap_is_reproducible_and_documented(self) -> None:
        deltas = [10.0, -5.0, 20.0, 0.0, 15.0]
        first = paired_ci(deltas, seed=101, resamples=BOOTSTRAP_RESAMPLES)
        again = paired_ci(deltas, seed=101, resamples=BOOTSTRAP_RESAMPLES)
        self.assertEqual(first, again, "同输入必须同区间")
        self.assertEqual(first["unit"], CI_UNIT)
        self.assertEqual(first["resamples"], BOOTSTRAP_RESAMPLES)
        self.assertLess(first["low_pp"], first["high_pp"])

    def test_constant_deltas_are_flagged_degenerate(self) -> None:
        block = paired_ci([5.0] * 8, seed=101)
        self.assertTrue(block["degenerate"])
        self.assertEqual(block["low_pp"], block["high_pp"])

    def test_effect_intervals_use_every_effect_key(self) -> None:
        cells = synthetic_cells(passes={"A": (0,), "B": (0, 1), "C": (0,), "D": (0, 1, 2)})
        intervals, deltas = effect_intervals(items_by_cell(cells), seed=SEEDS[0])
        self.assertEqual(sorted(intervals), sorted(EFFECT_KEYS))
        self.assertEqual(sorted(deltas), sorted(EFFECT_KEYS))
        for key, row in intervals.items():
            with self.subTest(effect=key):
                self.assertEqual(row["unit"], CI_UNIT)
                self.assertEqual(row["method"], CI_METHOD)
                self.assertEqual(row["pairs"], 3)
                self.assertGreaterEqual(row["resamples"], BOOTSTRAP_RESAMPLES)
                self.assertLessEqual(row["low_pp"], row["high_pp"])
        # 逐题差值与 §4.3 的代数一致：total_pp = ontology_pp + harness_pp + interaction_pp。
        for index in range(3):
            with self.subTest(question=index):
                self.assertAlmostEqual(
                    deltas["total_pp"][index],
                    deltas["ontology_pp"][index] + deltas["harness_pp"][index] + deltas["interaction_pp"][index],
                    places=6,
                )

    def test_mcnemar_crosses_alpha_between_five_and_six_discordant(self) -> None:
        five = mcnemar_exact(5, 0)
        six = mcnemar_exact(6, 0)
        self.assertGreater(five["p_value"], 0.05)
        self.assertFalse(five["improvement"])
        self.assertEqual(six["p_value"], 0.03125)
        self.assertTrue(six["improvement"])

    def test_mcnemar_needs_more_gains_than_losses(self) -> None:
        tied = mcnemar_exact(6, 6)
        self.assertEqual(tied["p_value"], 1.0)
        self.assertFalse(tied["improvement"])
        empty = mcnemar_exact(0, 0)
        self.assertTrue(empty["degenerate"])
        self.assertEqual(empty["p_value"], 1.0)

    def test_pair_counting_is_keyed_by_question_and_seed(self) -> None:
        left = [{"question_id": "q0", "seed": 101, "passed": False}, {"question_id": "q0", "seed": 202, "passed": True}]
        right = [{"question_id": "q0", "seed": 101, "passed": True}, {"question_id": "q0", "seed": 202, "passed": True}]
        block = mcnemar_from_pairs(left, right)
        self.assertEqual((block["n01"], block["n10"]), (1, 0))


class MatrixAlignmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.case = synthetic_case()
        self.cells = synthetic_cells()

    def test_aligned_matrix_passes(self) -> None:
        aligned = validate_matrix(self.case, self.cells, seeds=SEEDS)
        self.assertEqual(aligned["question_count"], 3)
        self.assertEqual(aligned["sample_count"], 9)
        self.assertEqual(aligned["snapshot_version"], "D_iter5")
        self.assertEqual(aligned["harness_versions"]["A"], aligned["harness_versions"]["B"])
        self.assertNotEqual(aligned["harness_versions"]["A"], aligned["harness_versions"]["C"])

    def test_missing_pair_is_rejected(self) -> None:
        cells = synthetic_cells()
        cells["D"]["items"].pop()
        with self.assertRaisesRegex(InvalidMatrix, "D 格题项截断"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_truncated_items_are_rejected(self) -> None:
        cells = synthetic_cells()
        cells["B"]["items"] = cells["B"]["items"][:1]
        with self.assertRaisesRegex(InvalidMatrix, "B 格题项截断"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_duplicate_paired_key_is_rejected(self) -> None:
        cells = synthetic_cells()
        cells["C"]["items"][1] = dict(cells["C"]["items"][0])
        with self.assertRaisesRegex(InvalidMatrix, "重复配对键"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_cross_cell_anchor_drift_is_rejected(self) -> None:
        cells = synthetic_cells()
        for row in cells["D"]["items"]:
            row["envelope"]["enterprise.data_snapshot"] = "D_other"
        with self.assertRaisesRegex(InvalidMatrix, "跨格 snapshot_version 漂移"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_axis_mismatch_is_rejected(self) -> None:
        cells = synthetic_cells()
        cells["A"]["axes"]["harness"] = "H1"
        with self.assertRaisesRegex(InvalidMatrix, "与声明"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_harness_not_swapped_is_rejected(self) -> None:
        # C/D 仍跑在 H0 上，Δ_H 不可测：这种"假配对"必须拒绝出具报告。
        cells = synthetic_cells()
        for cell in ("C", "D"):
            for row in cells[cell]["items"]:
                row["envelope"]["enterprise.harness_version"] = "harness-v1"
        with self.assertRaisesRegex(InvalidMatrix, "H1 未换到不同 harness 版本"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_missing_cell_is_rejected(self) -> None:
        cells = synthetic_cells()
        del cells["C"]
        with self.assertRaisesRegex(InvalidMatrix, "缺格 C"):
            validate_matrix(self.case, cells, seeds=SEEDS)

    def test_seed_replicas_floor_is_enforced(self) -> None:
        with self.assertRaisesRegex(InvalidMatrix, "重复次数"):
            validate_matrix(self.case, synthetic_cells(seeds=[101]), seeds=[101])


def _report(cell: str, **overrides: Any) -> dict[str, Any]:
    base = {
        "id": f"cfr_CF-test_{cell}",
        "candidate_id": f"CF-{cell}",
        "side": cell,
        "set_key": "counterfactual",
        "eval_batch_id": "cf-CF-test-101",
        "snapshot_version": "D_iter5",
        "dataset_version": "E_iter5",
        "model_version": "M_iter5",
        "harness_version": "H_iter5" if cell in ("A", "B") else "H_cf1",
        "seeds": list(SEEDS),
        "items": [{"question_id": f"q{i}", "seed": seed, "passed": True} for i in range(3) for seed in SEEDS],
        "aggregate": {"pass_rate": 100.0, "item_count": 9},
    }
    return {**base, **overrides}


class JointEvidenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.reports = {cell: _report(cell) for cell in CELLS}
        self.baseline = {"release_id": "R_iter5", "harness_version": "H_iter5", "release_bundle_id": "R_iter5"}
        self.content = {"data_snapshot": "D_iter5", "content_digest": "sha256:aaa", "row_count": 12, "source": "seed"}
        self.joint = build_joint_evidence(
            case={"id": "CF-test", "preset_kind": "ontology"},
            run_id="cfr-1",
            reports=self.reports,
            effects={"ontology_pp": 10.0, "harness_pp": 5.0, "interaction_pp": 1.0, "total_pp": 16.0},
            identity={"residual_pp": 0.0, "verified": True},
            confidence_intervals={"ontology_pp": {"low_pp": 1.0, "high_pp": 20.0}},
            active_baseline=self.baseline,
            snapshot_content=self.content,
            thresholds={"thresholds_version": "gate-thresholds-evo-v1", "max_negative_interaction": -0.02},
        )

    def test_clean_evidence_reverifies(self) -> None:
        self.assertEqual(verify_joint_evidence(self.joint, reports=self.reports, active_baseline=self.baseline, snapshot_content=self.content), [])
        self.assertEqual(self.joint["contract_version"], JOINT_CONTRACT_VERSION)
        self.assertEqual(self.joint["baseline"], self.baseline)
        self.assertEqual(self.joint["cells"]["A"]["report_id"], "cfr_CF-test_A")

    def test_missing_cell_blocks_evidence(self) -> None:
        with self.assertRaises(InvalidMatrix):
            build_joint_evidence(
                case={"id": "CF-test"},
                run_id="cfr-1",
                reports={cell: row for cell, row in self.reports.items() if cell != "D"},
                effects={},
                identity={},
                confidence_intervals={},
                active_baseline=self.baseline,
                snapshot_content=self.content,
                thresholds={},
            )

    def test_rebound_report_is_detected(self) -> None:
        rebound = {cell: {**row, "id": f"{row['id']}-other"} for cell, row in self.reports.items()}
        problems = verify_joint_evidence(self.joint, reports=rebound, active_baseline=self.baseline, snapshot_content=self.content)
        self.assertTrue(any("换绑" in text for text in problems))

    def test_same_id_content_rewrite_is_detected(self) -> None:
        rewritten = {cell: dict(row) for cell, row in self.reports.items()}
        rewritten["A"]["aggregate"] = {"pass_rate": 55.0, "item_count": 9}
        problems = verify_joint_evidence(self.joint, reports=rewritten, active_baseline=self.baseline, snapshot_content=self.content)
        self.assertTrue(any("同 ID 被改写" in text for text in problems))

    def test_superseded_baseline_is_detected(self) -> None:
        problems = verify_joint_evidence(
            self.joint,
            reports=self.reports,
            active_baseline={"release_id": "R_iter6", "harness_version": "H_iter6", "release_bundle_id": "R_iter6"},
            snapshot_content=self.content,
        )
        self.assertTrue(any("已被" in text for text in problems))

    def test_snapshot_content_drift_is_detected(self) -> None:
        drifted = {**self.content, "content_digest": "sha256:bbb"}
        problems = verify_joint_evidence(self.joint, reports=self.reports, active_baseline=self.baseline, snapshot_content=drifted)
        self.assertTrue(any("冻结投影内容" in text for text in problems))

    def test_h0_cells_must_run_on_the_active_baseline(self) -> None:
        stale = {cell: (_report(cell, harness_version="H_iter4") if cell in ("A", "B") else row) for cell, row in self.reports.items()}
        joint = build_joint_evidence(
            case={"id": "CF-test"},
            run_id="cfr-2",
            reports=stale,
            effects={"ontology_pp": 1.0, "harness_pp": 1.0, "interaction_pp": 0.0, "total_pp": 2.0},
            identity={"residual_pp": 0.0},
            confidence_intervals={},
            active_baseline=self.baseline,
            snapshot_content=self.content,
            thresholds={},
        )
        problems = verify_joint_evidence(joint, reports=stale, active_baseline=self.baseline, snapshot_content=self.content)
        self.assertTrue(any("不是当前活跃基线" in text for text in problems))

    def test_parent_metrics_are_reported_separately(self) -> None:
        # 候选亲本指标（B/C 单改格）只供离线搜索排序，不参与联合发布判定。
        parents = self.joint["parent_metrics"]
        self.assertEqual(parents["usage"], "offline_search_only")
        self.assertEqual(sorted(parents["cells"]), ["B", "C"])
        self.assertEqual(parents["cells"]["B"]["report_id"], self.reports["B"]["id"])
        self.assertNotIn("A", parents["cells"])

    def test_stable_baseline_picks_only_the_stable_row(self) -> None:
        rows = [
            {"id": "R_iter6", "status": "canary", "harness_version": "H_iter6", "release_bundle_id": "R_iter6"},
            {"id": "R_iter5", "status": "stable", "harness_version": "H_iter5", "release_bundle_id": "R_iter5"},
        ]
        self.assertEqual(stable_baseline(rows)["release_id"], "R_iter5")
        self.assertIsNone(stable_baseline([rows[0]]))


class JointVerdictTests(unittest.TestCase):
    def _evidence(self, interaction_pp: float) -> dict[str, Any]:
        return {
            "effects": {"ontology_pp": 10.0, "harness_pp": 1.0, "interaction_pp": interaction_pp, "total_pp": 11.0 + interaction_pp},
            "interaction_limit_pp": CONFLICT_BLOCK_PP,
            "identity_residual": 0.0,
            "baseline": {"release_id": "R_iter5"},
            "cells": {},
            "snapshot": {"content_digest": "sha256:aaa"},
        }

    def test_conflict_below_limit_blocks_joint_release(self) -> None:
        verdict = joint_verdict(self._evidence(-2.01), [])
        self.assertEqual(verdict["status"], "blocked")
        self.assertFalse(verdict["joint_release_allowed"])
        self.assertTrue(any("低于下限" in reason for reason in verdict["reasons"]))

    def test_exactly_at_limit_does_not_conflict(self) -> None:
        verdict = joint_verdict(self._evidence(CONFLICT_BLOCK_PP), [])
        self.assertNotEqual(verdict["status"], "blocked")

    def test_reverify_problems_force_block(self) -> None:
        verdict = joint_verdict(self._evidence(5.0), ["A 格报告缺失，联合判定不可复算"])
        self.assertEqual(verdict["status"], "blocked")
        self.assertFalse(verdict["joint_release_allowed"])


class GateJointItemTests(unittest.TestCase):
    """迭代 6 门控消费迭代 7 证据：not_run / blocked / fail / pass 四态与 -2.0pp 边界。"""

    def _status(self, joint: Mapping[str, Any] | None, *, problems: Sequence[str] = ()) -> dict[str, Any]:
        items: dict[str, dict[str, Any]] = {}
        measured: dict[str, Any] = {}
        gate = DeterministicReleaseGate(GateThresholds())
        gate._joint_interaction(
            GateInputs(candidate={}, reports=[], thresholds=GateThresholds(), joint=joint, joint_problems=problems),
            items,
            measured,
        )
        return items["joint_interaction"]

    def _joint(self, interaction_pp: float, **overrides: Any) -> dict[str, Any]:
        return {
            "status": "pass",
            "joint_release_allowed": True,
            "measured": {"interaction_pp": interaction_pp, "identity_residual": 0.0},
            "bound_to": {"contract_version": JOINT_CONTRACT_VERSION, "baseline": {"release_id": "R_iter5"}},
            **overrides,
        }

    def test_absent_evidence_is_not_run(self) -> None:
        row = self._status(None)
        self.assertEqual(row["status"], "not_run")
        self.assertIsNone(row["measured"])

    def test_conflict_is_fail_on_performance_tier(self) -> None:
        row = self._status(self._joint(-2.01))
        self.assertEqual(row["status"], "fail")
        self.assertEqual(row["tier"], "performance")
        self.assertEqual(row["threshold"], CONFLICT_BLOCK_PP)

    def test_value_at_limit_still_passes(self) -> None:
        self.assertEqual(self._status(self._joint(CONFLICT_BLOCK_PP))["status"], "pass")

    def test_stale_contract_is_blocked_not_passed(self) -> None:
        row = self._status(self._joint(5.0, bound_to={"contract_version": "joint-evidence-v0"}))
        self.assertEqual(row["status"], "blocked")
        self.assertIn("换绑", row["reason"])

    def test_counterfactual_block_reason_carries_through(self) -> None:
        row = self._status(self._joint(-50.0, status="blocked", joint_release_allowed=False, reasons=["交互项 -50.00 pp 低于下限 -2.00 pp"]))
        self.assertEqual(row["status"], "blocked")
        self.assertIn("低于下限", row["reason"])

    def test_failed_recheck_blocks_even_a_recorded_pass(self) -> None:
        """落账时的绿灯不是永久通行证：读取侧复核失败（报告被改写/换绑）必须阻断判定。"""
        row = self._status(self._joint(8.0), problems=["C 格报告缺失，联合判定不可复算"])
        self.assertEqual(row["status"], "blocked")
        self.assertIn("报告缺失", row["reason"])

    def test_clean_recheck_still_passes(self) -> None:
        self.assertEqual(self._status(self._joint(8.0), problems=[])["status"], "pass")


class LedgerGuardTests(unittest.TestCase):
    """写侧凭据边界与受理幂等：内存账本与 PostgreSQL 走同一套规则（见 0016 迁移授权矩阵）。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case_ids = [str(row["id"]) for row in cls.seed.cases]

    def ledger(self, *, writer: bool = True, submit: bool | None = None) -> InMemoryCounterfactualLedger:
        return InMemoryCounterfactualLedger.from_seed(self.seed, writer=writer, submit=submit)

    def test_write_plane_refusals_are_named_per_call(self) -> None:
        """完全无写权限的身份（writer=False, submit=False）在任何写入口上都被拒绝。"""
        ledger = self.ledger(writer=False, submit=False)
        calls = {
            "create_run": lambda: ledger.create_run(self.case_ids[0], idempotency_key="k", subject="online"),
            "transition": lambda: ledger.transition("cfr-x", "running"),
            "record_cell_report": lambda: ledger.record_cell_report("cfr-x", {"id": "r1", "side": "A"}),
            "claim_next": lambda: ledger.claim_next(worker="online"),
            "heartbeat": lambda: ledger.heartbeat("cfr-x"),
            "abandon_stale": lambda: ledger.abandon_stale(),
        }
        for label, call in calls.items():
            with self.subTest(call=label):
                with self.assertRaises(LedgerUnavailable):
                    call()

    def test_page_identity_accepts_cases_but_cannot_write_results(self) -> None:
        """受理面与评测写面分离：页面身份只能投 case_id 得到 queued，改不动状态也落不了报告。"""
        ledger = self.ledger(writer=False, submit=True)
        row, created = ledger.create_run(self.case_ids[0], idempotency_key="page-1", subject="page")
        self.assertTrue(created)
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["matrix"], [])
        for label, call in (
            ("transition", lambda: ledger.transition(str(row["id"]), "running")),
            ("record_cell_report", lambda: ledger.record_cell_report(str(row["id"]), {"id": "r1", "side": "A"})),
            ("claim_next", lambda: ledger.claim_next(worker="page")),
            ("heartbeat", lambda: ledger.heartbeat(str(row["id"]))),
            ("abandon_stale", lambda: ledger.abandon_stale()),
        ):
            with self.subTest(call=label):
                with self.assertRaises(LedgerUnavailable):
                    call()
        self.assertEqual(ledger.run(str(row["id"]))["status"], "queued")

    def test_idempotency_key_reuses_the_same_row(self) -> None:
        ledger = self.ledger()
        first, created = ledger.create_run(self.case_ids[0], idempotency_key="k1", subject="s")
        again, created_again = ledger.create_run(self.case_ids[0], idempotency_key="k1", subject="s")
        self.assertTrue(created)
        self.assertFalse(created_again)
        self.assertEqual(first["id"], again["id"])
        self.assertEqual(ledger.run(str(first["id"]))["status"], "queued")

    def test_reusing_a_key_for_another_case_conflicts(self) -> None:
        ledger = self.ledger()
        ledger.create_run(self.case_ids[0], idempotency_key="k1", subject="s")
        with self.assertRaises(RunConflict):
            ledger.create_run(self.case_ids[1], idempotency_key="k1", subject="s")

    def test_case_closed_for_running_is_rejected(self) -> None:
        rows = [{**dict(case), "can_run": False} for case in self.seed.cases]
        ledger = InMemoryCounterfactualLedger(
            cases=rows,
            statistics=self.seed.statistics,
            authority=self.seed.authority,
            snapshot=self.seed.snapshot,
            harness_views=self.seed.harness_views,
        )
        with self.assertRaises(CaseUnavailable):
            ledger.create_run(self.case_ids[0], idempotency_key="k2", subject="s")

    def test_run_state_machine_rejects_illegal_transitions(self) -> None:
        ledger = self.ledger()
        row, _created = ledger.create_run(self.case_ids[0], idempotency_key="k3", subject="s")
        with self.assertRaises(RunConflict):
            ledger.transition(row["id"], "completed", matrix=[{"cell": cell} for cell in CELLS])
        ledger.transition(row["id"], "running")
        done = ledger.transition(row["id"], "completed", matrix=[{"cell": cell} for cell in CELLS])
        self.assertEqual(done["status"], "completed")
        with self.assertRaises(RunConflict):
            ledger.transition(row["id"], "running")

    def test_claim_next_only_hands_out_queued_runs(self) -> None:
        ledger = self.ledger()
        row, _created = ledger.create_run(self.case_ids[0], idempotency_key="k4", subject="s")
        claimed = ledger.claim_next(worker="offline-1")
        self.assertEqual(claimed["id"], row["id"])
        self.assertEqual(claimed["status"], "running")
        self.assertIsNone(ledger.claim_next(worker="offline-2"))

    def test_case_public_projection_strips_judgment_material(self) -> None:
        row = public_case_row({"id": "CF-a", "title": "T", "domains": ["d"], "can_run": True, "questions": [{"truth": {"x": 1}}], "oracle": {"a": 1}})
        self.assertEqual(set(row), set(PUBLIC_CASE_FIELDS))
        for case in self.ledger().cases_public():
            self.assertEqual(set(case), set(PUBLIC_CASE_FIELDS))


class ProjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case_id = str(cls.seed.cases[0]["id"])

    def test_request_model_forges_are_rejected(self) -> None:
        self.assertEqual(CounterfactualRunRequest.model_validate({"case_id": self.case_id}).case_id, self.case_id)
        for payload in ({"case_id": self.case_id, "gate": "pass"}, {"case_id": self.case_id, "truth": {"a": 1}}, {"case_id": self.case_id, "seeds": [1, 2, 3]}, {}):
            with self.subTest(payload=payload):
                with self.assertRaises(ValidationError):
                    CounterfactualRunRequest.model_validate(payload)

    def test_incomplete_run_projects_empty_matrix_with_explanation(self) -> None:
        ledger = InMemoryCounterfactualLedger.from_seed(self.seed)
        row, _created = ledger.create_run(self.case_id, idempotency_key="p1", subject="s")
        detail = detail_for(row)
        self.assertEqual(detail["matrix"], [])
        self.assertEqual(detail["effects"], {})
        self.assertTrue(any("无评测结果" in note for note in detail["notes"]))
        text = repr(detail)
        for key in ("truth", "oracle", "expected_layer", "fact_rows", "drift_values", "checks"):
            self.assertNotIn(f"'{key}'", text)

    def test_blocked_run_keeps_failures_visible(self) -> None:
        ledger = InMemoryCounterfactualLedger.from_seed(self.seed)
        row, _created = ledger.create_run(self.case_id, idempotency_key="p2", subject="s")
        ledger.transition(row["id"], "running")
        blocked = ledger.transition(row["id"], "blocked", error="四格证据未对齐", failures=[{"id": "InvalidMatrix", "detail": "缺格 C"}])
        detail = detail_for(blocked)
        self.assertEqual(detail["status"], "blocked")
        self.assertEqual([item["id"] for item in detail["failures"]], ["InvalidMatrix"])
        self.assertEqual(detail["matrix"], [])


class HttpSurfaceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case_id = str(cls.seed.cases[0]["id"])
        cls.ledger = InMemoryCounterfactualLedger.from_seed(cls.seed, writer=True)
        app.state.settings = cls.settings
        app.state.store = build_store(cls.settings)
        app.state.counterfactual = cls.ledger
        cls.client = TestClient(app)

    def header(self, role: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {mint(self.settings, role)}"}

    def post(self, role: str, body: Mapping[str, Any], key: str):
        return self.client.post(
            "/api/counterfactual/runs",
            json=dict(body),
            headers={**self.header(role), "Idempotency-Key": key},
        )

    def test_missing_and_forged_credentials_are_401(self) -> None:
        self.assertEqual(self.client.get("/api/counterfactual/cases").status_code, 401)
        self.assertEqual(
            self.client.get("/api/counterfactual/cases", headers={"Authorization": "Bearer forged"}).status_code,
            401,
        )
        self.assertEqual(self.client.get("/api/counterfactual/runs/cfr-nope").status_code, 401)

    def test_other_tenant_is_403(self) -> None:
        for path in ("/api/counterfactual/cases", "/api/counterfactual/runs"):
            with self.subTest(path=path):
                self.assertEqual(self.client.get(path, headers=self.header("tenant_b_operator")).status_code, 403)

    def test_trigger_without_release_authority_is_403(self) -> None:
        response = self.post("operator", {"case_id": self.case_id}, "http-operator")
        self.assertEqual(response.status_code, 403)

    def test_unknown_run_is_404(self) -> None:
        self.assertEqual(self.client.get("/api/counterfactual/runs/cfr-nope", headers=self.header("release_manager")).status_code, 404)

    def test_invalid_body_is_422(self) -> None:
        for body in ({"case_id": self.case_id, "gate": "pass"}, {"case_id": ""}, {}):
            with self.subTest(body=body):
                self.assertEqual(self.post("authoritative_owner", body, "http-422").status_code, 422)

    def test_missing_idempotency_key_is_rejected(self) -> None:
        response = self.client.post("/api/counterfactual/runs", json={"case_id": self.case_id}, headers=self.header("authoritative_owner"))
        self.assertEqual(response.status_code, 422)

    def test_unknown_case_is_404(self) -> None:
        response = self.post("release_manager", {"case_id": "CF-not-registered"}, "http-404")
        self.assertEqual(response.status_code, 404)

    def test_accepted_run_is_queued_and_not_executed_online(self) -> None:
        response = self.post("release_manager", {"case_id": self.case_id}, "http-accept")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["status"], "queued")
        self.assertEqual(body["case_id"], self.case_id)
        detail = self.client.get(f"/api/counterfactual/runs/{body['id']}", headers=self.header("release_manager")).json()
        self.assertEqual(detail["matrix"], [])
        self.assertTrue(any("无评测结果" in note for note in detail["notes"]))
        listed = self.client.get("/api/counterfactual/runs", headers=self.header("operator")).json()
        self.assertIn(body["id"], [row["id"] for row in listed["runs"]])

    def test_idempotent_repost_returns_the_same_run(self) -> None:
        first = self.post("authoritative_owner", {"case_id": self.case_id}, "http-repeat").json()
        again = self.post("authoritative_owner", {"case_id": self.case_id}, "http-repeat")
        self.assertEqual(again.status_code, 200, again.text)
        self.assertEqual(again.json()["id"], first["id"])

    def test_reusing_a_key_for_another_case_is_409(self) -> None:
        self.post("authoritative_owner", {"case_id": self.case_id}, "http-shared-key")
        other = [str(row["id"]) for row in self.seed.cases if row["id"] != self.case_id][0]
        response = self.post("authoritative_owner", {"case_id": other}, "http-shared-key")
        self.assertEqual(response.status_code, 409)

    def test_case_list_only_exposes_public_fields(self) -> None:
        body = self.client.get("/api/counterfactual/cases", headers=self.header("operator")).json()
        self.assertEqual(len(body["cases"]), 3)
        for row in body["cases"]:
            self.assertEqual(set(row), set(PUBLIC_CASE_FIELDS))
            self.assertNotIn("truth", repr(row))
            self.assertNotIn("expected_layer", repr(row))


if __name__ == "__main__":
    unittest.main()
