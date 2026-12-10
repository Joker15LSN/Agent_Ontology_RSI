"""迭代 2 补修的回归测试：去重、真实锚点、冻结读门控与可信时钟。

四条 T02 断言各自落在最紧的接缝上：生成器（题干去重）、共享的窗口/锚点
helper、Worker 的锚点核验，以及与 Postgres 账本和 HTTP/SSE 共用同一判定的
内存账本读门控。``TrustedClockBoundary`` 补上防护修复的那一半：服务端时钟是
冻结判定的唯一输入，读者侧入参抬不动这道门。
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import unittest

from agent_ontology_rsi.evaluation.assets import ACTIVE_ROLLING_WINDOW, build_bundle
from agent_ontology_rsi.evaluation.ledger import (
    EvalAnchorUnavailable,
    InMemoryLedger,
    RollingBatchUnavailable,
    closed_rolling_window,
    frozen_window_keys,
)
from agent_ontology_rsi.evaluation.worker import ReplayWorker
from agent_ontology_rsi.runtime import Settings, parse_clock

FROZEN = parse_clock("2026-12-08T12:00:00Z")  # 落在 2026-W49 冻结期内
OPEN = parse_clock("2026-12-11T00:00:00Z")  # 全部冻结窗口已关闭
MID_W49 = parse_clock("2026-12-03T00:00:00Z")  # W49 采样中，W48 刚闭合
PRE_HISTORY = parse_clock("2026-11-22T23:59:59Z")  # 首个采样周 W47 尚未闭合
CREATOR = "demo-eval-lead"  # evaluator 的 Demo subject，用于“自称发起者”这一分支


def _settings() -> Settings:
    return dataclasses.replace(Settings.from_env(), store_backend="memory", observability_enabled=False)


class FixedSetDedup(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.asset = build_bundle()

    def test_no_prompt_collisions_across_fixed_sets(self) -> None:
        overlaps = self.asset.fixed_overlaps()
        self.assertTrue(overlaps)
        self.assertEqual({key: value for key, value in overlaps.items() if value}, {})

    def test_set_sizes_match_spec(self) -> None:
        counts = self.asset.counts()
        self.assertEqual(
            (counts["smoke"], counts["core"], counts["dev"], counts["blind"], counts["security"]),
            (12, 200, 200, 154, 120),
        )

    def test_rolling_and_security_banks_are_distinct(self) -> None:
        # 补修前 security 120 行只有 20 个不同问法、滚动集窗口内也撞题：凑数用例测不出判定差异。
        security = [row["prompt"] for row in self.asset.by_set("security")]
        self.assertEqual(len(security), 120)
        self.assertEqual(len(set(security)), 120)
        for window in ("2026-W47", "2026-W48", "2026-W49"):
            prompts = [
                row["prompt"] for row in self.asset.by_set("rolling") if row.get("window_key") == window
            ]
            self.assertEqual(len(prompts), 36, f"{window} must keep its sampled size")
            self.assertEqual(len(set(prompts)), 36, f"{window} sampled duplicate prompts")

    def test_deterministic_rebuild(self) -> None:
        again = build_bundle()
        self.assertEqual(again.dataset_hash, self.asset.dataset_hash)
        self.assertEqual(again.snapshot_fingerprint, self.asset.snapshot_fingerprint)

    def test_snapshot_facts_untouched_by_dedup(self) -> None:
        # 固定集换血不得改动冻结快照：D_iter2_20261211 的指纹必须保持稳定。
        facts = build_bundle()
        self.assertEqual(len(facts.facts), len(self.asset.facts))
        self.assertEqual(
            sorted(json.dumps(row, sort_keys=True, ensure_ascii=False) for row in facts.facts),
            sorted(json.dumps(row, sort_keys=True, ensure_ascii=False) for row in self.asset.facts),
        )


class WindowResolution(unittest.TestCase):
    def test_closed_window_selection(self) -> None:
        # 批次在周日 00:00 闭合的那一瞬即可用：闭合点是包含边界，不是下一天才放行。
        self.assertIsNone(closed_rolling_window(PRE_HISTORY))
        self.assertEqual(closed_rolling_window(parse_clock("2026-11-23T00:00:00Z")), "2026-W47")
        self.assertEqual(closed_rolling_window(MID_W49), "2026-W48")
        self.assertEqual(closed_rolling_window(FROZEN), ACTIVE_ROLLING_WINDOW)
        self.assertEqual(closed_rolling_window(OPEN), ACTIVE_ROLLING_WINDOW)

    def test_frozen_window_keys(self) -> None:
        rows = build_bundle().freeze_windows
        self.assertEqual(frozen_window_keys(rows, FROZEN), {ACTIVE_ROLLING_WINDOW})
        self.assertEqual(frozen_window_keys(rows, OPEN), set())
        # 冻结期起点即周闭合点：闭合那一瞬批次可读，但同时进入冻结窗口，两者由同一时钟判定。
        self.assertEqual(frozen_window_keys(rows, parse_clock("2026-12-07T00:00:00Z")), {ACTIVE_ROLLING_WINDOW})


class _StubWorkerLedger:
    """登记锚点与运行行不一致的最小 Worker 面。"""

    def __init__(self, asset) -> None:
        self.asset = asset

    def dataset_version(self, dataset_version: str):
        return {
            "dataset_version": dataset_version,
            "snapshot_id": "D_other",
            "evaluation_version": "eval-v1",
            "model_version": "M_demo",
        }

    def snapshot_head(self):
        return {"snapshot_id": self.asset.snapshot_id, "fingerprint": self.asset.snapshot_fingerprint}


class WorkerAnchorVerification(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = _settings()
        self.asset = build_bundle()

    def _run(self) -> dict:
        return {
            "dataset_version": self.asset.dataset_version,
            "snapshot_version": self.asset.snapshot_id,
            "evaluation_version": self.asset.evaluation_version,
            "model_version": self.asset.model_version,
        }

    def test_mismatch_fails_loudly(self) -> None:
        worker = ReplayWorker(self.settings, _StubWorkerLedger(self.asset))
        with self.assertRaises(EvalAnchorUnavailable):
            worker._verify_anchors(self._run())

    def test_unregistered_dataset_fails_loudly(self) -> None:
        class _Empty(_StubWorkerLedger):
            def dataset_version(self, dataset_version: str):
                return None

        worker = ReplayWorker(self.settings, _Empty(self.asset))
        with self.assertRaises(EvalAnchorUnavailable):
            worker._verify_anchors(self._run())

    def test_aligned_anchors_pass(self) -> None:
        ledger = InMemoryLedger(asset=self.asset)
        worker = ReplayWorker(self.settings, ledger)
        worker._verify_anchors(self._run())


class EnvelopeAnchors(unittest.TestCase):
    def test_replay_envelope_carries_run_anchors(self) -> None:
        asset = build_bundle()
        ledger = InMemoryLedger(asset=asset, clock=OPEN)
        ledger.submit(ledger.option("opt-smoke"), ["evaluator"], "demo-eval-lead")
        worker = ReplayWorker(_settings(), ledger)
        asyncio.run(worker.drain(idle_ticks=1))
        document = ledger.traces[0]["document"]
        envelope = document["envelope"]
        self.assertEqual(envelope["enterprise.data_snapshot"], asset.snapshot_id)
        self.assertEqual(envelope["enterprise.evaluation_version"], asset.evaluation_version)
        self.assertEqual(envelope["enterprise.model_version"], asset.model_version)
        # D01 发布包字段仍走 release_bundle 语义，不被评测锚点覆盖。
        self.assertEqual(envelope["enterprise.release_bundle_id"], "R_demo")


class FreezeReadGate(unittest.TestCase):
    def setUp(self) -> None:
        self.asset = build_bundle()

    def _rolling_run(self, clock) -> tuple[InMemoryLedger, str]:
        ledger = InMemoryLedger(asset=self.asset, clock=clock)
        run = ledger.submit(ledger.option("opt-rolling"), ["evaluator"], "demo-eval-lead")
        return ledger, run["id"]

    def test_submit_pins_window_key(self) -> None:
        ledger, run_id = self._rolling_run(FROZEN)
        self.assertEqual(ledger.run_rows[run_id]["window_key"], ACTIVE_ROLLING_WINDOW)

    def test_no_closed_batch_fails(self) -> None:
        ledger = InMemoryLedger(asset=self.asset, clock=PRE_HISTORY)
        with self.assertRaises(RollingBatchUnavailable):
            ledger.submit(ledger.option("opt-rolling"), ["evaluator"], "demo-eval-lead")

    def test_evolution_blocked_during_freeze(self) -> None:
        ledger, run_id = self._rolling_run(FROZEN)
        self.assertIsNone(ledger.run(run_id, ["evolution"], "demo-evolution-svc"))
        self.assertEqual(ledger.runs(["evolution"], "demo-evolution-svc"), [])

    def test_evaluator_keeps_access_during_freeze(self) -> None:
        ledger, run_id = self._rolling_run(FROZEN)
        self.assertIsNotNone(ledger.run(run_id, ["evaluator"], "demo-eval-lead"))

    def test_evolution_reads_after_freeze_closes(self) -> None:
        ledger, run_id = self._rolling_run(FROZEN)
        ledger.clock = OPEN
        self.assertIsNotNone(ledger.run(run_id, ["evolution"], "demo-evolution-svc"))

    def test_fixed_set_never_visible_to_evolution(self) -> None:
        ledger = InMemoryLedger(asset=self.asset, clock=OPEN)
        ledger.submit(ledger.option("opt-full-554"), ["evaluator"], "demo-eval-lead")
        visible = ledger.runs(["evolution"], "demo-evolution-svc", limit=50)
        self.assertTrue(all(row["option_id"] != "opt-full-554" for row in visible))

    def test_claim_carries_window_key(self) -> None:
        ledger, _ = self._rolling_run(FROZEN)
        claimed = ledger.claim()
        self.assertEqual(claimed["window_key"], ACTIVE_ROLLING_WINDOW)

    def test_unattributed_rolling_run_stays_hidden(self) -> None:
        # 自检发现的真实缺口：无 window_key 的滚动运行曾被当成"不在冻结集合里"而放行。
        # 归因不明的批次一律 fail-closed，DB 投影视图与此判定同源。
        ledger, run_id = self._rolling_run(OPEN)
        ledger.run_rows[run_id]["window_key"] = None
        self.assertIsNone(ledger.run(run_id, ["evolution"], "demo-evolution-svc"))
        self.assertEqual(ledger.runs(["evolution"], "demo-evolution-svc"), [])
        self.assertIsNotNone(ledger.run(run_id, ["evaluator"], "demo-eval-lead"))

    def test_worker_refuses_rolling_run_without_window(self) -> None:
        ledger = InMemoryLedger(asset=self.asset, clock=OPEN)
        ledger.submit(ledger.option("opt-rolling"), ["evaluator"], "demo-eval-lead")
        run = ledger.claim()
        run["window_key"] = None
        worker = ReplayWorker(_settings(), ledger)
        with self.assertRaises(EvalAnchorUnavailable):
            asyncio.run(worker._process(run))


class TrustedClockBoundary(unittest.TestCase):
    """冻结判定的时钟只在可信服务端手里：读者能提供的每一项入参都抬不动这道门。

    补修前 SQL 投影视图按会话参数 ``ontology.demo_clock`` 判定冻结，而任何 PostgreSQL 会话都能自行
    ``SET`` 两段式自定义参数——授权边界等于握在读者手里。账本侧的门控不受这个问题影响，这里锁住它
    仍然只服从服务端时钟，使 0004 撤下数据库报告面后 HTTP/SSE 依旧是唯一的授权读入口。
    数据库半边的断言（视图与会话时钟已不存在、读者无报告授权）需要真实角色身份，落在 ``eval-verify``。
    """

    def setUp(self) -> None:
        self.ledger = InMemoryLedger(asset=build_bundle(), clock=FROZEN)
        self.run = self.ledger.submit(self.ledger.option("opt-rolling"), ["evaluator"], CREATOR)

    def test_self_claimed_creatorship_does_not_lift_the_freeze(self) -> None:
        # 冻结检查在“本人发起”之后仍然生效：读者无法靠自称发起者读到冻结批次。
        self.assertIsNone(self.ledger.run(self.run["id"], ["evolution"], CREATOR))
        self.assertEqual(self.ledger.runs(["evolution"], CREATOR, limit=50), [])

    def test_only_the_server_clock_moves_the_gate(self) -> None:
        self.ledger.clock = OPEN
        self.assertIsNotNone(self.ledger.run(self.run["id"], ["evolution"], CREATOR))
        self.assertEqual(
            [row["id"] for row in self.ledger.runs(["evolution"], CREATOR, limit=50)],
            [self.run["id"]],
        )

    def test_evaluator_grading_is_not_gated_by_the_freeze(self) -> None:
        # 冻结只挡进化侧的消费：evaluator 在冻结期内照常读到同一运行。
        self.assertIsNotNone(self.ledger.run(self.run["id"], ["evaluator"], CREATOR))


if __name__ == "__main__":
    unittest.main()
