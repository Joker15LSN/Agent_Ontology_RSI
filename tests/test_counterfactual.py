"""迭代 7 后端面的回归测试：效应代数、配对统计、齐套拒绝、证据绑定与接口边界。

断言贴着规格的数值边界：恒等式残差必须为 0、Bootstrap 重采样次数与单位必须如实登记、
McNemar 在 5/6 条不一致对两侧跨过 0.05、交互项 -2.00pp 放行而 -2.01pp 阻断。
四格统计面（分钟级）由 ``counterfactual-verify`` 承担；本文件其余部分只跑**不需要执行**
就能证伪的内容，只有 ``OracleSeamTests``、``RetrievalTruthTests`` 与 ``EvidenceTraceTests``
会真过内核装配——越界的策略取值要在构造器那一刻就被抓住，而不是留到四格跑完才发现"注入没生效"。
这三组每题只重放一次（脚本模型 + 内存 store），`python -m unittest` 仍是秒级且无 PostgreSQL 依赖。
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import unittest
from typing import Any, Mapping, Sequence

from fastapi.testclient import TestClient
from pydantic import ValidationError

from agent_ontology_rsi.api import app
from agent_ontology_rsi.counterfactual.contracts import (
    BASELINE_HARNESS,
    BOOTSTRAP_RESAMPLES,
    CELLS,
    CI_METHOD,
    CI_UNIT,
    CONFLICT_BLOCK_PP,
    CaseUnavailable,
    CounterfactualRunRequest,
    EFFECT_KEYS,
    IDENTITY_TOLERANCE,
    InvalidMatrix,
    LedgerUnavailable,
    ORACLE_BY_ID,
    RunConflict,
    RunForbidden,
    projection_for,
)
from agent_ontology_rsi.counterfactual.diagnosis import first_deviation
from agent_ontology_rsi.counterfactual.engine import detail_for, run_once_case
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
    SeedDocument,
    audit_seed,
    load_counterfactual_seed,
    public_case_row,
)
from agent_ontology_rsi.counterfactual.matrix import (
    CELL_AXES,
    CellSide,
    cell_release,
    cell_setup,
    harness_for,
    live_baseline_release,
    run_identity,
    run_once,
    validate_matrix,
)
from agent_ontology_rsi.counterfactual.oracle import (
    CONTEXT_ORACLE_PATCH,
    apply_intervention,
    intervention_patch,
    policy_feasibility,
)
from agent_ontology_rsi.counterfactual.statistics import (
    decompose,
    effect_intervals,
    mcnemar_exact,
    mcnemar_from_pairs,
    paired_ci,
)
from agent_ontology_rsi.counterfactual.verify import PRIVATE_KEYS
from agent_ontology_rsi.evolution_center.contracts import GateThresholds
from agent_ontology_rsi.evolution_center.gate import DeterministicReleaseGate, GateInputs
from agent_ontology_rsi.identity import mint
from agent_ontology_rsi.retrieval import apply_retrieval_policy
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

    def test_recurring_cell_scores_do_not_fake_a_residual(self) -> None:
        """三种子均值天然是 1/3 这类循环小数：显示精度不能造出"统计不自洽"。

        这组读数就是真跑的 CF-retrieval-drift 落下来的（A=1/3、D=5/9 换算成百分点）。若按四个
        分量各自舍入后再核对恒等式，会得到 1e-4 pp 的假残差——齐套的配对证据反而被阻断，而门控
        看到的"残差非零"其实是显示精度。
        """
        block = decompose({"A": 33.333333, "B": 0.0, "C": 0.0, "D": 55.555556})
        self.assertEqual(block["residual_pp"], 0.0)
        self.assertTrue(block["verified"])
        self.assertEqual(
            [block[key] for key in EFFECT_KEYS],
            [-33.333333, -33.333333, 88.888889, 22.222223],
        )
        self.assertLessEqual(
            abs(block["ontology_pp"] + block["harness_pp"] + block["interaction_pp"] - block["total_pp"]),
            IDENTITY_TOLERANCE,
            "分量相加要能对上发布的总值，否则报告自相矛盾",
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
            {
                "id": "R_iter5",
                "status": "stable",
                "harness_version": "H_iter5",
                "assets_dir": "docker/harness/v1",
                "assets_version": "harness-assets-v1",
                "anchors": {"release_bundle_id": "R_iter5", "tool_registry_version": "T_iter5"},
            },
        ]
        baseline = stable_baseline(rows)
        self.assertEqual(baseline["release_id"], "R_iter5")
        self.assertIsNone(stable_baseline([rows[0]]))
        # 基线轴要绑整棵资产树，不只是版本号：缺树就装不出"线上正在服务的那一份"策略文档。
        self.assertEqual(baseline["assets_dir"], "docker/harness/v1")
        self.assertEqual(baseline["assets_version"], "harness-assets-v1")
        self.assertEqual(baseline["tool_registry_version"], "T_iter5")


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

    def test_idempotency_key_does_not_cross_subjects(self) -> None:
        ledger = self.ledger()
        mine, _created = ledger.create_run(self.case_ids[0], idempotency_key="k5", subject="alice")
        with self.assertRaises(RunForbidden) as refused:
            ledger.create_run(self.case_ids[0], idempotency_key="k5", subject="bob")
        self.assertNotIn("cfr-", str(refused.exception), "拒绝的文案不得带出他人的受理单号")
        # 拒绝也不得改写归属：换身份复用同一把键之后，键仍指向原主体的那一行。
        self.assertEqual(str(ledger.by_idempotency("k5")["id"]), str(mine["id"]))
        self.assertEqual(ledger.run(mine["id"])["subject"], "alice")
        with self.assertRaises(RunForbidden):
            ledger.create_run(self.case_ids[1], idempotency_key="k5", subject="bob")
        with self.assertRaises(RunConflict):
            ledger.create_run(self.case_ids[1], idempotency_key="k5", subject="alice")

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

    def test_another_identity_reusing_the_key_is_403_without_receipt(self) -> None:
        first = self.post("release_manager", {"case_id": self.case_id}, "http-cross-identity").json()
        self.assertNotEqual(
            self.header("release_manager"),
            self.header("authoritative_owner"),
            "两个角色须是不同的签名主体，否则这条验收什么都没验到",
        )
        response = self.post("authoritative_owner", {"case_id": self.case_id}, "http-cross-identity")
        self.assertEqual(response.status_code, 403, response.text)
        self.assertNotIn(first["id"], response.text, "403 不得把别人的受理单号说出去")
        self.assertNotIn(self.case_id, response.text, "403 也不得泄漏对方提交的是哪个案例")
        # 归属未被改写：原主体重放同一把键仍拿回自己那一行。
        replay = self.post("release_manager", {"case_id": self.case_id}, "http-cross-identity")
        self.assertEqual(replay.status_code, 200, replay.text)
        self.assertEqual(replay.json()["id"], first["id"])

    def test_case_list_only_exposes_public_fields(self) -> None:
        body = self.client.get("/api/counterfactual/cases", headers=self.header("operator")).json()
        self.assertEqual(len(body["cases"]), 3)
        for row in body["cases"]:
            self.assertEqual(set(row), set(PUBLIC_CASE_FIELDS))
            self.assertNotIn("truth", repr(row))
            self.assertNotIn("expected_layer", repr(row))


class OracleSeamTests(unittest.TestCase):
    """§4.4 六类 Oracle 探针：各自在登记的接缝上无异常跑通，且取值确实换了行为。

    这一组**要过内核装配**，因为「策略补丁越界」不会退回默认值——它在 ``ContextConfig``
    构造处抛 ValidationError，于是每条探针都以运行期异常收口，看起来像注入没生效。
    执行范围锁在一题一探针上，四格配对统计仍归 ``counterfactual-verify``。
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.store = build_store(cls.settings)
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case = cls.seed.case("CF-onto-caliber")
        cls.identity = run_identity(cls.settings)
        cls.question = str(cls.case["questions"][0]["id"])
        cls.probes: dict[str, tuple[dict[str, Any], Any, Any]] = {}
        for plan in cls.case["interventions"]:
            cell = str(plan.get("cell") or "A")
            injected = dict(plan.get("injected") or {})
            release, view = cell_setup(cls.settings, cls.case, cell, cls.store)
            view = apply_intervention(
                view,
                {"id": plan["id"], "operator": ORACLE_BY_ID[str(plan["id"])]["operator"], "injected": injected},
            )
            harness = harness_for(cls.settings, view.store, cls.store)
            side = asyncio.run(
                run_once(
                    harness,
                    cls.question,
                    identity=cls.identity,
                    cell=cell,
                    seed=101,
                    release=release,
                    assets=view.assets,
                )
            )
            cls.probes[str(plan["id"])] = (injected, view, side)

    def test_every_registered_probe_survives_assembly(self) -> None:
        self.assertEqual(set(self.probes), set(ORACLE_BY_ID), "六类 Oracle 要各有探针，缺一即有接缝未被验证")
        for probe_id, (_injected, _view, side) in sorted(self.probes.items()):
            with self.subTest(probe=probe_id):
                self.assertNotIn("ValidationError", side.error or "")
                # 拦截是被测行为，崩溃不是：只有装配/运行期异常才算探针跑不通。
                self.assertIn(side.observed, {"verified", "blocked"}, f"探针 {probe_id} 在接缝上崩溃: {side.error}")

    def test_each_probe_moves_the_layer_it_claims(self) -> None:
        for probe_id, (injected, view, _side) in sorted(self.probes.items()):
            with self.subTest(probe=probe_id):
                self.assertTrue(
                    self._took_effect(probe_id, injected, view),
                    f"探针 {probe_id} 注入后未在对应接缝上留下可见变化",
                )

    def _took_effect(self, probe_id: str, injected: Mapping[str, Any], view: Any) -> bool:
        body = {name: dict(document.body) for name, document in view.assets.policies.items()}
        version = {name: document.version for name, document in view.assets.policies.items()}
        if probe_id == "oi-ontology":
            return view.store.mandatory_constraint()["constraint_id"] == injected["constraint"]["constraint_id"]
        if probe_id == "oi-retrieval":
            return (
                body["ontology_retrieval"]["score_floor"] == injected["policy"]["score_floor"]
                and body["ontology_retrieval"]["top_k"] == injected["policy"]["top_k"]
                and version["ontology_retrieval"].endswith("+oracle")
            )
        if probe_id == "oi-context":
            block = body["context_engineering"]
            return (
                (block["trigger_ratio"], block["reserve_ratio"], block["max_pin_blocks"])
                == (0.9, 0.2, 6)
                and version["context_engineering"].endswith("+oracle")
            )
        if probe_id == "oi-plan":
            return injected["hint"] in str(body["planning"].get("hint") or "")
        if probe_id == "oi-verification":
            return (
                body["verification"]["max_corrections"] == injected["policy"]["max_corrections"]
                and version["verification"].endswith("+oracle")
            )
        if probe_id == "oi-tool-result":
            truth = dict(self.case["questions"][0].get("truth") or {})
            if truth.get("kind") == "headcount":
                row = view.store.headcount_metric(str(truth["unit"]), str(truth["period"]), str(truth["authoritative_caliber"]))
                return row["headcount"] == injected["headcount"]["headcount"] and row["oracle_injected"] is True
            row = view.store.contract_metric(str(truth["region"]), int(truth["signed_year"]), str(truth["authoritative_caliber"]))
            return row["amount_wan"] == injected["contract"]["amount_wan"] and row["oracle_injected"] is True
        raise AssertionError(f"未覆盖的探针: {probe_id}")

    def test_context_probe_stays_inside_the_constructor_domain(self) -> None:
        from agentscope.agent import ContextConfig

        _release, view = cell_setup(self.settings, self.case, "A", self.store)
        component, patch = intervention_patch("Oracle Context", None)
        self.assertEqual(component, "context_engineering")
        merged = {**dict(view.assets.policies["context_engineering"].body), **patch}
        ContextConfig(trigger_ratio=float(merged["trigger_ratio"]), reserve_ratio=float(merged["reserve_ratio"]))
        self.assertIsNone(policy_feasibility(component, merged))
        # 定义域取自构造器本身：越界取值必须在这里点名，而不是留到装配处抛异常。
        self.assertIsNotNone(policy_feasibility("context_engineering", {"trigger_ratio": 0.95}))

    def test_seed_audit_refuses_an_unassemblable_probe(self) -> None:
        self.assertEqual(audit_seed(self.seed), [], "随种子发布的探针必须能在真实接缝上装配")
        tampered = copy.deepcopy(self.seed.raw)
        for case in tampered["cases"]:
            for plan in case.get("interventions") or []:
                if plan.get("id") == "oi-context":
                    plan["injected"]["policy"]["trigger_ratio"] = 0.95
        problems = audit_seed(SeedDocument(raw=tampered))
        self.assertTrue(
            any("oi-context" in item and "不可装配" in item for item in problems),
            f"越界的压缩预算必须被装载阶段拒绝: {problems}",
        )


class RetrievalTruthTests(unittest.TestCase):
    """轨迹里的 ``ontology.browse`` 必须是模型真正拿到的那份读数。

    §4.2 R3 归因与 Oracle Retrieval 的恢复证据都从这条事件读召回集合。事件记 3 条、模型
    只见 1 条时，H0 的 0.50 下限与 H1 的 0.40 下限在判定上无从区分，CF-retrieval-drift 的
    B/D 两格就会算出同一个结果——轴取值进不了判定，是这一版最先踩到的坑。
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.store = build_store(cls.settings)
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case = cls.seed.case("CF-retrieval-drift")
        cls.identity = run_identity(cls.settings)
        cls.cells: dict[str, tuple[Any, dict[str, Any]]] = {}
        for cell in ("B", "D"):  # O1 侧的候选集里才有 0.45 / 0.44 这两条越界读数
            release, view = cell_setup(cls.settings, cls.case, cell, cls.store)
            harness = harness_for(cls.settings, view.store, cls.store)
            rows: dict[str, Any] = {}
            for question in cls.case["questions"]:
                qid = str(question["id"])
                rows[qid] = asyncio.run(
                    run_once(
                        harness,
                        qid,
                        identity=cls.identity,
                        cell=cell,
                        seed=101,
                        release=release,
                        assets=view.assets,
                    )
                )
            cls.cells[cell] = (view, rows)

    def test_recorded_event_only_reports_the_surviving_candidates(self) -> None:
        for cell, (_view, sides) in sorted(self.cells.items()):
            for qid, side in sorted(sides.items()):
                for row in side.payloads("ontology.browse"):
                    with self.subTest(cell=cell, question=qid):
                        block = row.get("retrieval_policy") or {}
                        self.assertTrue(block, "读数要登记它是在哪份检索策略下裁切的")
                        floor = float(block["score_floor"])
                        self.assertLessEqual(len(row["returned_ids"]), int(block["top_k"]))
                        self.assertEqual(len(row["returned_ids"]), len(row["scores"]))
                        self.assertTrue(all(float(score) >= floor for score in row["scores"]))
                        self.assertGreaterEqual(int(block["returned_before_trim"]), len(row["returned_ids"]))
                        self.assertEqual(row["empty_hit"], not row["returned_ids"])

    def test_the_data_seam_reports_the_trim_it_applied(self) -> None:
        """同一道题在两格里候选集相同、留住的条数不同——差别只能是分数下限。"""
        _view_b, sides_b = self.cells["B"]
        _view_d, sides_d = self.cells["D"]
        qid = "cf_r_headcount_ref"
        raw = _view_b.store.browse_terms(str(sides_b[qid].payloads("ontology.browse")[0]["query"]))
        trimmed_b, trimmed_d = sides_b[qid].payloads("ontology.browse")[0], sides_d[qid].payloads("ontology.browse")[0]
        self.assertGreater(len(raw["returned_ids"]), len(trimmed_b["returned_ids"]), "数据面记的应是裁切前的条数")
        self.assertEqual(int(trimmed_b["retrieval_policy"]["returned_before_trim"]), len(raw["returned_ids"]))
        self.assertEqual(int(trimmed_d["retrieval_policy"]["returned_before_trim"]), len(raw["returned_ids"]))
        self.assertNotEqual(trimmed_b["returned_ids"], trimmed_d["returned_ids"])
        floor_b = float(trimmed_b["retrieval_policy"]["score_floor"])
        floor_d = float(trimmed_d["retrieval_policy"]["score_floor"])
        self.assertLess(floor_d, floor_b)
        band = [
            score
            for score in trimmed_d["scores"]
            if float(score) < floor_b
        ]
        self.assertTrue(band, "放宽下限要多留住读数，否则两格判定无从区分")

    def test_the_trim_rule_is_applied_once_and_is_idempotent(self) -> None:
        payload = {
            "query": "在职人数",
            "returned_ids": ["a", "b", "c"],
            "scores": [1.0, 0.45, 0.44],
            "empty_hit": False,
        }
        policy = {"top_k": 5, "score_floor": 0.5, "max_hops": 2, "fusion": ""}
        once = apply_retrieval_policy(payload, policy)
        twice = apply_retrieval_policy(once, policy)
        self.assertEqual(once["returned_ids"], ["a"])
        self.assertEqual(once["retrieval_policy"]["returned_before_trim"], 3)
        self.assertEqual(twice, once, "接缝上的防御性重复施加不得改写裁切前条数")
        self.assertEqual(apply_retrieval_policy({"error": "store unavailable"}, policy).get("returned_ids"), None)


class BlindLabelLeakTests(unittest.TestCase):
    """§4.4 盲测标签只以聚合值出网：逐条 ``declared``/``agrees`` 即泄漏。

    首偏离本来是给验收复看用的（层 + 轨迹 + 步点），一旦顺手记下期望层，接口就把每题的
    标准答案发给了页面——统计侧的对照只能留在离线链上。
    """

    def test_first_deviation_carries_no_judgment_label(self) -> None:
        side = CellSide(question_id="q1", seed=101, cell="B", trace_id="tr-1", events=[{"name": "ontology.browse"}])
        row = first_deviation(side, ["R3", "R2"])
        self.assertEqual(row["layer"], "R3")
        self.assertEqual(row["trace_id"], "tr-1")
        self.assertNotIn("declared", row)
        self.assertNotIn("agrees", row)

    def test_projection_strips_labels_from_legacy_rows(self) -> None:
        block = {
            "primary_layer": "R3",
            "confidence": "single",
            "layers": [],
            "samples": 1,
            "confirmed": 0,
            "attribution_accuracy": 0.5,
            "first_deviations": [
                {
                    "question_id": "q1",
                    "seed": 101,
                    "cell": "B",
                    "layer": "R3",
                    "trace_id": "tr-1",
                    "event_index": 0,
                    "layers": ["R3"],
                    "declared": "R3",
                    "agrees": True,
                }
            ],
            "start_version": {},
            "notes": [],
        }
        detail = projection_for({"id": "cfr-1", "case_id": "CF-a", "status": "completed", "diagnosis": block})
        payload = detail.model_dump()
        text = json.dumps(payload, ensure_ascii=False)
        self.assertNotIn("declared", text)
        self.assertNotIn('"agrees"', text)
        self.assertEqual(payload["diagnosis"]["attribution_accuracy"], 0.5, "聚合准确率仍是公开面")

    def test_selfcheck_knows_the_leaking_keys(self) -> None:
        self.assertIn("declared", PRIVATE_KEYS)
        self.assertIn("agrees", PRIVATE_KEYS)


class BaselineBindingTests(unittest.TestCase):
    """§5.5 基线轴取自判定时刻的现役发布：种子里的 ``R_iter5`` 只是素材快照。

    绿光必须建立在"线上正在服务的那一份"上，所以发布包、harness 版本与**资产树**都从发布账本
    取。账本没登记可装载的树时给的是明确失败（落账为 ``blocked``），而不是一次悄悄跑在旧树上的
    绿灯——后者会让一次退役发布上的读数冒充现役基线，四格配对从起点就不成立。
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.store = build_store(cls.settings)
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case = cls.seed.case("CF-onto-caliber")
        cls.live = {
            "release_id": "R_iter6",
            "release_bundle_id": "R_iter6",
            "harness_version": "H_iter6",
            "assets_dir": "docker/harness/v2",
            "assets_version": "harness-assets-v2",
            "tool_registry_version": "T_iter6",
        }
        cls.seed_release = cell_release(cls.case, "A")

    def test_h0_cells_follow_the_live_release_and_its_tree(self) -> None:
        self.assertEqual(self.seed_release["harness_axis"], BASELINE_HARNESS)
        for cell in ("A", "B"):
            bound = cell_release(self.case, cell, live_baseline=self.live)
            with self.subTest(cell=cell):
                self.assertEqual(bound["id"], "R_iter6")
                self.assertEqual(bound["anchors"]["harness_version"], "H_iter6")
                self.assertEqual(bound["anchors"]["release_bundle_id"], "R_iter6")
                self.assertEqual(bound["anchors"]["tool_registry_version"], "T_iter6")
                self.assertEqual(bound["assets_dir"], "docker/harness/v2")
                self.assertEqual(bound["assets_version"], "harness-assets-v2")
                self.assertNotEqual(bound["id"], self.seed_release["id"], "基线轴不再自证种子里抄的发布号")

    def test_candidate_axis_keeps_its_own_tree(self) -> None:
        # H1 侧（C/D）是候选树，现役发布换到哪儿都不该跟着换——否则 Δ_H 测的就不是那一轴。
        for cell in ("C", "D"):
            bound = cell_release(self.case, cell, live_baseline=self.live)
            with self.subTest(cell=cell):
                self.assertNotEqual(bound["anchors"]["harness_version"], "H_iter6")
                self.assertNotEqual(bound["assets_dir"], "docker/harness/v2")

    def test_a_live_row_without_an_asset_tree_is_a_named_refusal(self) -> None:
        partial = {"release_id": "R_x", "release_bundle_id": "R_x", "harness_version": "H_x"}
        with self.assertRaises(InvalidMatrix) as caught:
            live_baseline_release(self.case, partial)
        text = str(caught.exception)
        self.assertIn("assets_dir", text)
        self.assertIn("assets_version", text)
        with self.assertRaises(InvalidMatrix):
            cell_release(self.case, "A", live_baseline=partial)

    def test_an_unregistered_live_tree_blocks_the_run_with_a_readable_reason(self) -> None:
        ghost = {**self.live, "assets_dir": "docker/harness/never-shipped", "assets_version": "harness-assets-ghost"}
        with self.assertRaises(InvalidMatrix) as caught:
            cell_setup(self.settings, self.case, "A", self.store, live_baseline=ghost)
        reason = str(caught.exception)
        self.assertIn("harness-assets-ghost", reason)
        self.assertIn("docker/harness/never-shipped", reason)

        ledger = InMemoryCounterfactualLedger.from_seed(self.seed, writer=True)
        row = asyncio.run(
            run_once_case(
                self.settings,
                ledger,
                "CF-onto-caliber",
                store=self.store,
                active_baseline=ghost,
                idempotency_key="live-tree-missing",
            )
        )
        self.assertEqual(row["status"], "blocked", "装不出基线树要说得出是哪棵树，而不是挂着或半张矩阵")
        self.assertEqual([item["id"] for item in row["failures"]], ["InvalidMatrix"])
        self.assertEqual(row["matrix"], [])
        self.assertTrue(any("harness-assets-ghost" in str(item["detail"]) for item in row["failures"]))

    def test_live_binding_does_not_open_a_stale_baseline_to_pass(self) -> None:
        """绑定不是橡皮图章：按旧活跃基线落的证据，换到更新的现役发布后仍要被判为陈旧。"""
        reports = {cell: _report(cell) for cell in CELLS}
        content = {"data_snapshot": "D_iter5", "content_digest": "sha256:aaa", "row_count": 12, "source": "seed"}
        joint = build_joint_evidence(
            case={"id": "CF-test", "preset_kind": "ontology"},
            run_id="cfr-stale",
            reports=reports,
            effects={"ontology_pp": 4.0, "harness_pp": 2.0, "interaction_pp": 0.5, "total_pp": 6.5},
            identity={"residual_pp": 0.0, "verified": True},
            confidence_intervals={},
            active_baseline=self.live,
            snapshot_content=content,
            thresholds={"thresholds_version": "gate-thresholds-evo-v1", "max_negative_interaction": -0.02},
        )
        self.assertEqual(joint["baseline"]["assets_version"], "harness-assets-v2", "证据要说清绑的是哪棵树")
        self.assertEqual(joint["parent_metrics"]["usage"], "offline_search_only")
        promoted = {**self.live, "release_id": "R_iter7", "release_bundle_id": "R_iter7", "harness_version": "H_iter7"}
        problems = verify_joint_evidence(
            joint,
            reports=reports,
            active_baseline=promoted,
            snapshot_content=content,
        )
        self.assertTrue(any("已被" in text for text in problems))
        self.assertFalse(joint_verdict(joint, problems)["joint_release_allowed"])


class EvidenceTraceTests(unittest.TestCase):
    """§4.4 可追溯性：报告里的 ``trace_id`` 要么真能回放，要么干脆不给。

    离线链写的每条轨迹都要过 :class:`contracts.TraceEnvelope`（``extra="forbid"``）——一旦把
    报告列名 ``dataset_version`` 当成锚点注入封套，整条轨迹就进隔离区：落账的句柄谁都查不到，
    "可追溯"只剩一个字符串。同时，读不到轨迹的身份也不该拿到句柄，所以投影面按调用方的归属
    逐条裁剪（``GET /api/traces/{id}`` 同一口径），记录本身留着，句柄变 null。
    """

    UNKNOWN = "tr-never-ingested"

    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        cls.store = build_store(cls.settings)
        cls.seed = load_counterfactual_seed(cls.settings)
        cls.case = cls.seed.case("CF-onto-caliber")
        cls.identity = run_identity(cls.settings)
        release, view = cell_setup(cls.settings, cls.case, "A", cls.store)
        harness = harness_for(cls.settings, view.store, cls.store)
        cls.side = asyncio.run(
            run_once(
                harness,
                "cf_o_temporal",
                identity=cls.identity,
                cell="A",
                seed=101,
                release=release,
                assets=view.assets,
            )
        )
        cls.trace_id = str(cls.side.trace_id)
        cls.ledger = InMemoryCounterfactualLedger.from_seed(cls.seed, writer=True)
        row, _created = cls.ledger.create_run("CF-onto-caliber", idempotency_key="trace-crop", subject="offline-runner")
        cls.run_id = str(row["id"])
        handles = [cls.trace_id, cls.UNKNOWN]
        cls.ledger.transition(
            cls.run_id,
            "running",
            interventions=[
                {
                    "id": "oi-context",
                    "operator": "Oracle Context",
                    "seam": "context_engineering",
                    "cell": "A",
                    "layer": "R2",
                    "recovered": True,
                    "evidence": [
                        {"question_id": "cf_o_temporal", "seed": 101, "trace_id": handle} for handle in handles
                    ],
                }
            ],
            diagnosis={
                "primary_layer": "R2",
                "confidence": "single",
                "samples": 1,
                "confirmed": 1,
                "attribution_accuracy": 1.0,
                "first_deviations": [
                    {
                        "question_id": "cf_o_temporal",
                        "seed": 101,
                        "cell": "A",
                        "layer": "R2",
                        "trace_id": cls.trace_id,
                        "event_index": 3,
                        "layers": ["R2"],
                        "declared": "R2",
                        "agrees": True,
                    }
                ],
                "notes": ["首偏离取自离线重放"],
            },
        )
        cls.ledger.transition(cls.run_id, "completed", notes=["证据引用按调用方归属裁剪"])
        app.state.settings = cls.settings
        app.state.store = cls.store
        app.state.counterfactual = cls.ledger
        cls.client = TestClient(app)

    def detail(self, role: str) -> dict[str, Any]:
        response = self.client.get(f"/api/counterfactual/runs/{self.run_id}", headers={"Authorization": f"Bearer {mint(self.settings, role)}"})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def handles(self, detail: Mapping[str, Any]) -> list[Any]:
        rows = [row for row in detail["interventions"][0]["evidence"]]
        rows += list(detail["diagnosis"]["first_deviations"])
        return [row.get("trace_id") for row in rows]

    def test_offline_trajectory_survives_the_envelope_contract(self) -> None:
        document = self.store.trace(self.trace_id)
        self.assertIsNotNone(document, "离线轨迹没落库，报告里的句柄就是空头支票")
        self.assertEqual(self.store.quarantined(10), [], "封套越界的轨迹会整条进隔离区")
        envelope = document["envelope"]
        self.assertNotIn("enterprise.dataset_version", envelope, "题库版本走 enterprise.evaluation_version")
        self.assertEqual(envelope["enterprise.harness_version"], self.case["harness_views"]["H0"]["harness_version"])
        self.assertEqual(envelope["trace_id"], self.trace_id)

    def test_trace_origins_answers_known_handles_in_one_batch(self) -> None:
        origins = self.store.trace_origins([self.trace_id, self.UNKNOWN])
        self.assertEqual(sorted(origins), [self.trace_id], "查不到的句柄直接缺席，不返回空壳")
        columns = origins[self.trace_id]
        self.assertEqual(columns["question_id"], "cf_o_temporal")
        self.assertEqual(columns["owner_subject"], self.identity.subject)
        self.assertTrue(columns["visibility"])

    def test_an_authorized_identity_replays_the_surviving_handle(self) -> None:
        detail = self.detail("domain_analyst")
        self.assertEqual(
            self.handles(detail),
            [self.trace_id, None, self.trace_id],
            "同部门受限域的读取方应拿到回放句柄，查无此行的仍不给",
        )
        replay = self.client.get(
            f"/api/traces/{self.trace_id}",
            headers={"Authorization": f"Bearer {mint(self.settings, 'domain_analyst')}"},
        )
        self.assertEqual(replay.status_code, 200, replay.text)
        self.assertEqual(replay.json()["question_id"], "cf_o_temporal")

    def test_an_unauthorized_read_keeps_the_record_without_the_handle(self) -> None:
        for role in ("operator", "evaluator"):
            with self.subTest(role=role):
                detail = self.detail(role)
                self.assertEqual(self.handles(detail), [None, None, None])
                record = detail["interventions"][0]["evidence"][0]
                self.assertEqual(record["question_id"], "cf_o_temporal")
                self.assertEqual(record["seed"], 101)
                deviation = detail["diagnosis"]["first_deviations"][0]
                self.assertEqual(deviation["layer"], "R2")
                self.assertEqual(deviation["event_index"], 3)
                refused = self.client.get(
                    f"/api/traces/{self.trace_id}",
                    headers={"Authorization": f"Bearer {mint(self.settings, role)}"},
                )
                self.assertEqual(refused.status_code, 404, "句柄给了也不该回放得动")

    def test_cropping_does_not_leak_the_blind_label(self) -> None:
        # 裁剪只动 trace_id：历史行里残留的 declared/agrees 仍由投影模型挡在外面。
        text = json.dumps(self.detail("domain_analyst"), ensure_ascii=False)
        self.assertNotIn("declared", text)
        self.assertNotIn("agrees", text)


if __name__ == "__main__":
    unittest.main()
