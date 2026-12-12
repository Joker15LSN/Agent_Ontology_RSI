"""迭代 8 后端面的回归测试：判定边界、幂等重放、离线写护栏与 ``/api/scheduler`` 状态码语义。

断言贴着规格的数值边界：新增轨迹 29/30 不开批、准确率下降 5.0 pp 整不算高优（**严格大于**）、
预算 80% 只预警 / 100% 才熔断常规批次而高优事件继续、轮次 7 可跑 / 8 触顶、放量阶梯只有
0/10/100 三档。端到端剧本（触发 → 双 Owner → 灰度 → 模拟 24 小时 → 晋升 → 5 分钟内实测回滚）
由 ``scheduler-verify`` 承担；本文件只跑**不需要分钟级执行**就能证伪的内容——越权的写、
带不进服务端的字段、重放不该产生的第二次副作用，以及页面读到的就是 Worker 落账的那一份。
"""

from __future__ import annotations

import copy
import dataclasses
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from fastapi.testclient import TestClient
from pydantic import ValidationError

from agent_ontology_rsi.api import app
from agent_ontology_rsi.identity import (
    AUTHORITATIVE_OWNER,
    GOVERNANCE_APPROVER,
    OPERATOR,
    RELEASE_MANAGER,
    TENANT_B_OPERATOR,
    mint,
)
from agent_ontology_rsi.release_center.contracts import ReleaseForbidden
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.scheduler import contracts, supervisor
from agent_ontology_rsi.scheduler import release as release_bridge
from agent_ontology_rsi.scheduler import trigger as clock
from agent_ontology_rsi.scheduler.contracts import (
    ApproveRequest,
    RollbackRequest,
    SchedulerConflict,
    SchedulerForbidden,
    SchedulerInvalid,
    TriggerRequest,
)
from agent_ontology_rsi.scheduler.ledger import InMemorySchedulerLedger, replay_guard
from agent_ontology_rsi.scheduler.overview import overview_projection
from agent_ontology_rsi.scheduler.seed import load_scheduler_seed
from agent_ontology_rsi.store import build_store

MOMENT = datetime(2026, 11, 5, 2, 0, 0, tzinfo=timezone.utc)
# 请求侧唯一"看起来像时间"的字段名都不该出现在受理模型里。
SMUGGLABLE = {"at", "now", "moment", "clock", "weight_percent", "tokens_spent", "tokens", "role", "roles", "subject", "tenant", "actor"}


def _actor(subject: str, role: str) -> dict[str, Any]:
    return {"subject": subject, "role": role, "label": subject, "tenant": "T_ACME"}


def _owner() -> dict[str, Any]:
    return _actor("demo-authoritative-owner", AUTHORITATIVE_OWNER)


def _governance() -> dict[str, Any]:
    return _actor("demo-governance-approver", GOVERNANCE_APPROVER)


def _release_manager() -> dict[str, Any]:
    return _actor("demo-release-manager", RELEASE_MANAGER)


def _trigger(kind: str, **fields: Any) -> TriggerRequest:
    return TriggerRequest(kind=kind, **fields)  # type: ignore[arg-type]


class _SnapshotReleaseLedger:
    """只读的发布账本替身：用于把"没有在服务态的稳定包"这类边界状态喂给同一份投影函数。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def rows(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]

    def get(self, release_id: str) -> dict[str, Any] | None:
        return next((dict(row) for row in self._rows if str(row.get("id")) == str(release_id)), None)


class Stage:
    """一组判定的独立舞台：内存调度账本 + 内存发布账本，互不污染（无 PostgreSQL 依赖）。"""

    def __init__(self, *, writer: bool = True, moment: datetime = MOMENT, with_proof: bool = False) -> None:
        self.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        self.seed = load_scheduler_seed(self.settings)
        self.moment = moment
        self.ledger = InMemorySchedulerLedger.from_seed(self.seed, writer=writer)
        self.release = release_bridge.make_release_ledger(self.settings, offline=True)
        if writer:
            self.boot = supervisor.bootstrap(
                self.settings,
                self.ledger,
                moment=moment,
                with_proof=with_proof,
                release_ledger=self.release,
            )
        else:
            self.boot = {}

    def accept(self, request: TriggerRequest, key: str, *, actor: dict[str, Any] | None = None, roles: list[str] | None = None, moment: datetime | None = None):
        return self.ledger.accept_trigger(
            request,
            actor=actor or _owner(),
            roles=roles or [AUTHORITATIVE_OWNER],
            idempotency_key=key,
            moment=moment or self.moment,
        )

    def approve(self, job_id: str, domain: str, key: str, *, actor: dict[str, Any], roles: list[str], decision: str = "approve", expected_revision: int | None = None, moment: datetime | None = None):
        row = self.ledger.job(job_id) or {}
        return self.ledger.approve(
            job_id,
            ApproveRequest(
                domain=domain,
                decision=decision,
                reason="回归测试签批",
                expected_revision=int(row.get("revision") or 0) if expected_revision is None else expected_revision,
            ),
            actor=actor,
            roles=roles,
            idempotency_key=key,
            moment=moment or self.moment,
        )

    def park_roi_job(self, key: str = "test-roi-job") -> str:
        """把跨域 ROI 任务推到"等待双 Owner 签批"，供签批/放量/回滚类断言复用。"""
        job, _replayed = self.accept(_trigger("cross_domain_roi_demo"), key)
        job_id = str(job["id"])
        supervisor.advance_job(self.settings, self.ledger, job_id, worker="test-worker", moment=self.moment, release_ledger=self.release)
        return job_id


class ContractBoundaryTests(unittest.TestCase):
    """判定与状态码语义只在 contracts.py 一处：这里把 §5.6/§6.1 的数值边界钉住。"""

    def test_thresholds_are_locked_values(self) -> None:
        self.assertEqual(contracts.TRAJECTORY_THRESHOLD, 30)
        self.assertEqual(contracts.DAYS_THRESHOLD, 7)
        self.assertEqual(contracts.ACCURACY_DROP_PP_THRESHOLD, 5.0)
        self.assertEqual(contracts.MAX_ROUNDS, 8)
        self.assertEqual(contracts.CANARY_WEIGHT_PERCENT, 10)
        self.assertEqual(contracts.CANARY_OBSERVE_HOURS, 24)
        self.assertEqual(contracts.L4_MAX_NODES, 6)
        self.assertEqual(len(contracts.L4_OPERATORS), 4)
        self.assertEqual(len(set(contracts.BUSINESS_DOMAINS)), 4)

    def test_accuracy_drop_is_strictly_over_five_pp(self) -> None:
        for drop, due in ((4.9, False), (5.0, False), (5.01, True), (12.0, True)):
            with self.subTest(drop=drop):
                self.assertEqual(contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=drop)["due"], due)

    def test_schema_and_caliber_events_are_always_high_priority(self) -> None:
        for event in ("ddl_change", "metric_release"):
            with self.subTest(event=event):
                verdict = contracts.high_priority_due(event_type=event, accuracy_drop_pp=None)
                self.assertTrue(verdict["due"])
                self.assertEqual(verdict["rule"], "schema_ddl_or_caliber_release")

    def test_budget_breaker_ladder(self) -> None:
        limit = contracts.MONTHLY_TOKEN_LIMIT
        half = contracts.budget_state(int(limit * 0.5))
        warn = contracts.budget_state(int(limit * 0.8))
        pause = contracts.budget_state(limit)
        self.assertFalse(half["warning_active"])
        self.assertTrue(warn["warning_active"])
        self.assertFalse(warn["paused_regular"])
        self.assertTrue(pause["paused_regular"])
        # 熔断挡的是常规批次，安全/Schema 兼容性工作继续（§5.6 保留项）。
        self.assertTrue(pause["emergency_still_allowed"])

    def test_round_cap(self) -> None:
        self.assertEqual([contracts.rounds_exhausted(count) for count in (0, 7, 8, 9)], [False, False, True, True])

    def test_release_ladder_only_has_three_rungs(self) -> None:
        stage = Stage()
        rows = stage.release.rows()
        self.assertTrue(rows, "发布账本应有 seeded 版本")
        candidate = release_bridge.canary_release_id(rows) or str(rows[0]["id"])
        revision = int((stage.release.get(candidate) or {}).get("revision") or 0)
        self.assertEqual(contracts.CANARY_WEIGHT_PERCENT, 10)
        for weight in (5, 55, 99, -1, 101):
            with self.subTest(weight=weight):
                with self.assertRaises(SchedulerInvalid):
                    release_bridge.rollout(
                        stage.release,
                        candidate,
                        weight_percent=weight,
                        expected_revision=revision,
                        reason="非法阶梯演练",
                        actor=_release_manager(),
                        roles=[RELEASE_MANAGER],
                        idempotency_key=f"ladder-{weight}",
                    )

    def test_requests_carry_no_server_side_authority(self) -> None:
        for name, model in (("trigger", TriggerRequest), ("approve", ApproveRequest), ("rollback", RollbackRequest)):
            with self.subTest(model=name):
                self.assertFalse(set(model.model_fields) & SMUGGLABLE, sorted(set(model.model_fields) & SMUGGLABLE))

    def test_extra_fields_are_rejected_not_ignored(self) -> None:
        for payload in (
            {"kind": "regular_batch", "at": "2026-11-12T00:00:00+00:00"},
            {"kind": "regular_batch", "tokens_spent": 0},
            {"domain": "operations", "decision": "approved", "reason": "x", "expected_revision": 1, "weight_percent": 100},
            {"reason": "x", "expected_revision": 1, "release_id": "R_iter6", "role": RELEASE_MANAGER},
        ):
            with self.subTest(payload=payload):
                model = TriggerRequest if "kind" in payload else (ApproveRequest if "domain" in payload else RollbackRequest)
                with self.assertRaises(ValidationError):
                    model.model_validate(payload)

    def test_validate_trigger_rejects_out_of_policy_values(self) -> None:
        for request in (
            _trigger("make_me_admin"),
            _trigger("high_priority_event", event_type="vibes"),
            _trigger("high_priority_event", event_type="accuracy_drop", accuracy_drop_pp=9.0),
            _trigger("high_priority_event", event_type="ddl_change", domain="nope"),
        ):
            with self.subTest(kind=request.kind, event=request.event_type):
                with self.assertRaises(SchedulerInvalid):
                    contracts.validate_trigger(request)

    def test_job_state_machine_has_no_side_door(self) -> None:
        self.assertEqual(list(contracts.JOB_STATES)[0], "queued")
        self.assertIn("canary_observing", contracts.JOB_TRANSITIONS["running"])
        self.assertEqual(contracts.JOB_TRANSITIONS["awaiting_approval"], ("canary_observing", "failed"))
        self.assertTrue(contracts.JOB_TERMINAL)


class AcceptIdempotencyTests(unittest.TestCase):
    """同一身份同一体重放只生效一次；跨身份复用键与同键换体各自报错（§4.5 幂等兜底）。"""

    def setUp(self) -> None:
        self.stage = Stage()

    def test_replay_guard_requires_a_usable_key(self) -> None:
        for key in (None, "", "x", " ", "a" * 200):
            with self.subTest(key=key):
                with self.assertRaises(SchedulerInvalid):
                    replay_guard(key)
        self.assertEqual(replay_guard("  key-1  "), "key-1")

    def test_same_identity_same_body_replays_the_row(self) -> None:
        first, created = self.stage.accept(_trigger("regular_batch"), "key-accept")
        replay, again = self.stage.accept(_trigger("regular_batch"), "key-accept")
        self.assertFalse(created)
        self.assertTrue(again)
        self.assertEqual(first["id"], replay["id"])
        self.assertEqual(len(self.stage.ledger.jobs(limit=50)), 1)

    def test_cross_identity_key_reuse_is_forbidden(self) -> None:
        self.stage.accept(_trigger("regular_batch"), "key-shared")
        with self.assertRaises(SchedulerForbidden):
            self.stage.accept(_trigger("regular_batch"), "key-shared", actor=_release_manager(), roles=[RELEASE_MANAGER])

    def test_worker_plane_replays_its_own_keys_across_process_labels(self) -> None:
        """崩溃恢复的硬保证：自动触发键属于离线写入面，不属于某个进程标签。

        Worker 换 ``--worker`` 名字重启、运维改跑一次性 ``scheduler-tick``，都必须能重放同一批
        ``worker:*`` 键；否则"键已存在、身份不认"会把队列永久锁死。放宽的只有写入面自身——
        人在 HTTP 面上复用 Worker 的键照旧 403。
        """
        key = "worker:regular:2026-11-05T02:00:00+00:00"
        request = _trigger("regular_batch")
        first, first_replayed = self.stage.ledger.enqueue_triggered(
            request,
            actor=supervisor.worker_actor("scheduler-worker-A", self.stage.settings),
            idempotency_key=key,
            moment=self.stage.moment,
        )
        self.assertFalse(first_replayed)
        again, replayed_again = self.stage.ledger.enqueue_triggered(
            request,
            actor=supervisor.worker_actor("cli:scheduler-tick", self.stage.settings),
            idempotency_key=key,
            moment=self.stage.moment + timedelta(minutes=5),
        )
        self.assertTrue(replayed_again)
        self.assertEqual(first["id"], again["id"])
        self.assertEqual(len([row for row in self.stage.ledger.jobs(limit=50) if row.get("kind") == "regular_batch"]), 1)
        with self.assertRaises(SchedulerForbidden):
            self.stage.accept(request, key)

    def test_worker_plane_replay_still_rejects_a_different_body(self) -> None:
        key = "worker:event:evt-ddl"
        self.stage.ledger.enqueue_triggered(
            _trigger("high_priority_event", event_type="ddl_change", domain="asset"),
            actor=supervisor.worker_actor("scheduler-worker-A", self.stage.settings),
            idempotency_key=key,
            moment=self.stage.moment,
        )
        with self.assertRaises(SchedulerConflict):
            self.stage.ledger.enqueue_triggered(
                _trigger("high_priority_event", event_type="metric_release", domain="asset"),
                actor=supervisor.worker_actor("cli:scheduler-tick", self.stage.settings),
                idempotency_key=key,
                moment=self.stage.moment,
            )

    def test_same_key_other_body_is_conflict(self) -> None:
        self.stage.accept(_trigger("regular_batch"), "key-swap")
        with self.assertRaises(SchedulerConflict):
            self.stage.accept(_trigger("high_priority_event", event_type="ddl_change", domain="asset"), "key-swap")

    def test_trigger_needs_an_authorised_role(self) -> None:
        with self.assertRaises(SchedulerForbidden):
            self.stage.accept(_trigger("regular_batch"), "key-role", actor=_actor("demo-operator", OPERATOR), roles=[OPERATOR])

    def test_budget_breaker_blocks_regular_but_not_events(self) -> None:
        spent = contracts.MONTHLY_TOKEN_LIMIT
        self.stage.ledger.write_settings({"budget": {**dict(self.stage.ledger.budget()), "tokens_spent": spent}}, moment=self.stage.moment)
        with self.assertRaises(SchedulerConflict):
            self.stage.accept(_trigger("regular_batch"), "key-paused")
        emergency, _created = self.stage.accept(_trigger("high_priority_event", event_type="ddl_change", domain="asset"), "key-emergency")
        self.assertEqual(emergency["priority"], "high")
        self.assertEqual(emergency["status"], "queued")


class OfflineWriterGuardTests(unittest.TestCase):
    """常驻 api 身份（writer=False）没有一条路径能推进执行、扣费或改写判定输入。"""

    def setUp(self) -> None:
        self.online = Stage(writer=False)
        self.writer = Stage()
        self.job_id = str(self.writer.accept(_trigger("regular_batch"), "key-guard")[0]["id"])

    def test_online_identity_refuses_every_execution_write(self) -> None:
        ledger = self.online.ledger
        calls = {
            "claim_next": lambda: ledger.claim_next(worker="api", moment=MOMENT),
            "charge_round": lambda: ledger.charge_round(self.job_id, round_idx=0, idempotency_key="k", tokens=1, moment=MOMENT),
            "record_step": lambda: ledger.record_step(self.job_id, {"role": "observer", "attempt": 0, "idempotency_key": "k"}, moment=MOMENT),
            "write_settings": lambda: ledger.write_settings({"budget": {"tokens_spent": 0}}, moment=MOMENT),
            "reset_checkpoint": lambda: ledger.reset_checkpoint(moment=MOMENT),
            "advance_clock": lambda: clock.advance_clock(ledger, MOMENT + timedelta(days=9)),
            "enqueue_triggered": lambda: ledger.enqueue_triggered(_trigger("regular_batch"), actor=_actor("worker:x", "scheduler_worker"), idempotency_key="k", moment=MOMENT),
            "abandon_stale": lambda: ledger.abandon_stale(seconds=0, moment=MOMENT),
        }
        for label, call in calls.items():
            with self.subTest(write=label):
                with self.assertRaises(SchedulerForbidden):
                    call()

    def test_online_identity_can_read_the_same_projection(self) -> None:
        # 护栏只挡写：首屏与队列投影在线身份下照常可读。
        self.assertTrue(self.online.ledger.budget())
        self.assertEqual(len(self.online.ledger.jobs(limit=50)), 0)


class WorkerRoundTests(unittest.TestCase):
    """7 角色状态机 + 崩溃重启：同一候选、同一扣费记录、同一发布动作只生效一次。"""

    def setUp(self) -> None:
        self.stage = Stage()
        self.job, _created = self.stage.accept(_trigger("regular_batch"), "key-round")
        self.job_id = str(self.job["id"])
        # 轮次开始前的快照：崩溃重启的 Worker 读到的就是这一行（round_count 尚未抬升）。
        self.snapshot = self.stage.ledger.job(self.job_id) or {}

    def _round(self, worker: str, *, moment: datetime | None = None, job: dict[str, Any] | None = None) -> dict[str, Any]:
        return supervisor.run_round(
            self.stage.settings,
            self.stage.ledger,
            job or self.snapshot,
            worker=worker,
            moment=moment or self.stage.moment,
            release_ledger=self.stage.release,
        )

    def _step_keys(self) -> list[str]:
        return [str(row["idempotency_key"]) for row in self.stage.ledger._read_steps(self.job_id)]

    def test_one_round_runs_the_seven_roles_in_contract_order(self) -> None:
        report = self._round("worker-A")
        self.assertEqual([item["role"] for item in report["trail"]], list(contracts.SUPERVISOR_ROLES))
        self.assertTrue(all(item["status"] == "done" for item in report["trail"]))
        # 每个节点各带一把轮内幂等键，且一一对应（§5.3 的 per-step 键）。
        keys = self._step_keys()
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(len(keys), len(contracts.SUPERVISOR_ROLES))
        self.assertTrue(all(key.startswith(f"{self.job_id}:r1:") for key in keys))

    def test_rerun_of_the_same_round_charges_once(self) -> None:
        first = self._round("worker-A")
        steps_before = len(self.stage.ledger._read_steps(self.job_id))
        charges_before = len(self.stage.ledger.charges(self.job_id))
        replay = self._round("worker-A", job=copy.deepcopy(self.snapshot), moment=self.stage.moment + timedelta(minutes=1))
        self.assertTrue(first["charged"])
        self.assertFalse(replay["charged"])
        self.assertEqual(replay["tokens_charged"], 0)
        self.assertEqual(sorted(replay["replayed_roles"]), sorted(contracts.SUPERVISOR_ROLES))
        self.assertEqual(len(self.stage.ledger._read_steps(self.job_id)), steps_before)
        self.assertEqual(len(self.stage.ledger.charges(self.job_id)), charges_before)
        row = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(int(row["round_count"]), 1)
        self.assertEqual(int(row["tokens_spent"]), contracts.ROUND_TOKEN_COST)

    def test_killed_lease_is_reclaimed_and_replays_finished_nodes(self) -> None:
        self._round("worker-A")
        round_one_keys = self._step_keys()
        charges_after_one = len(self.stage.ledger.charges(self.job_id))
        # Worker A 的容器在轮次中途被杀：租约失联后回收，Worker B 重新领取同一个任务。
        self.stage.ledger.claim_next(worker="worker-A", moment=self.stage.moment)
        abandoned = self.stage.ledger.abandon_stale(seconds=0.0, moment=self.stage.moment + timedelta(minutes=2))
        self.assertIn(self.job_id, [str(item) for item in abandoned])
        claimed = self.stage.ledger.claim_next(worker="worker-B", moment=self.stage.moment + timedelta(minutes=3))
        self.assertEqual(str((claimed or {})["id"]), self.job_id)
        rerun = self._round("worker-B", job=copy.deepcopy(self.snapshot), moment=self.stage.moment + timedelta(minutes=4))
        self.assertFalse(rerun["charged"], "重启后重跑第一轮不得再扣一次费")
        self.assertEqual(sorted(rerun["replayed_roles"]), sorted(contracts.SUPERVISOR_ROLES))
        self.assertEqual(self._step_keys(), round_one_keys, "已落库节点不得新增第二行")
        self.assertEqual(len(self.stage.ledger.charges(self.job_id)), charges_after_one)
        charge_keys = [str(row["idempotency_key"]) for row in self.stage.ledger.charges(self.job_id)]
        self.assertEqual(len(charge_keys), len(set(charge_keys)), "同一轮不得出现两条扣费记录")

    def test_frozen_clock_restart_resumes_mid_round_from_durable_rows(self) -> None:
        stage = Stage()
        job, _ = stage.accept(_trigger("cross_domain_roi_demo"), "mid-round-crash")
        job_id = job["id"]
        stage.ledger.claim_next(worker="scheduler-worker", moment=MOMENT)
        # Stop between the first durable step and the rest of the paid round.
        run_role = supervisor.run_role

        def crash(ledger, key, role, *args, **kwargs):
            if role == "diagnosis":
                raise InterruptedError
            return run_role(ledger, key, role, *args, **kwargs)

        with patch.object(supervisor, "run_role", crash), self.assertRaises(InterruptedError):
            supervisor.advance_job(stage.settings, stage.ledger, job_id, moment=MOMENT, release_ledger=stage.release)
        snapshot = stage.ledger.job_row(job_id)["snapshot_version"]
        self.assertTrue(snapshot)
        result = supervisor.tick(stage.settings, stage.ledger, moment=MOMENT, release_ledger=stage.release)
        recovered = stage.ledger.job_row(job_id)
        self.assertEqual(recovered["status"], "awaiting_approval")
        self.assertEqual(recovered["snapshot_version"], snapshot)
        self.assertEqual(recovered["round_count"], 1)
        self.assertEqual(len(stage.ledger.charges(job_id)), 1)
        self.assertEqual(len(stage.ledger._read_steps(job_id)), 7)
        self.assertEqual(result["reports"][0]["rounds"][0]["replayed_roles"], ["observer"])

    def test_declared_drop_does_not_override_measured_priority(self) -> None:
        for domain, declared, priority in (("operations", 20, "regular"), ("workforce", 0, "high")):
            request = _trigger("high_priority_event", event_type="accuracy_drop", domain=domain, accuracy_drop_pp=declared)
            row, _ = self.stage.accept(request, f"drop-{domain}")
            self.assertEqual(row["priority"], priority)

    def test_managed_release_rejects_direct_increase(self) -> None:
        from agent_ontology_rsi.release_center.contracts import ReleaseConflict

        candidate = self.stage.release.get("R_iter6")
        candidate["scheduler_managed"] = True
        with self.assertRaisesRegex(ReleaseConflict, "双签"):
            release_bridge.rollout(
                self.stage.release, candidate["id"], weight_percent=100, expected_revision=candidate["revision"],
                reason="手动放量", actor=_release_manager(), roles=[RELEASE_MANAGER], idempotency_key="manual-promotion",
            )

    def test_background_jobs_cannot_take_roi_traffic(self) -> None:
        from agent_ontology_rsi.scheduler.seed import before_canary

        stage = self.stage
        stage.release.release_rows = before_canary(stage.release.rows(), stage.seed.release_binding)
        result = supervisor.advance_job(stage.settings, stage.ledger, self.job_id, moment=MOMENT, release_ledger=stage.release)
        self.assertEqual(result["status_after"], "completed")
        self.assertFalse(result["release_actions"])
        self.assertEqual(stage.release.get("R_iter6")["weight_percent"], 0)
        self.assertEqual(stage.release.get("R_iter5")["weight_percent"], 100)

    def test_role_failures_are_recorded_and_capped(self) -> None:
        report = self._round("worker-A")
        self.assertEqual(report["role_failures"], [], "确定性角色不应在正常链路里失败")
        self.assertTrue(set(contracts.DETERMINISTIC_ROLES) <= set(contracts.SUPERVISOR_ROLES))
        self.assertEqual(len(contracts.SUPERVISOR_ROLES), 7)
        attempts = {int(item["attempt"]) for item in report["trail"]}
        self.assertTrue(attempts <= {0, 1}, "重试必须有限次")

    def test_step_rows_carry_their_output_at_the_top_level(self) -> None:
        """节点行的读形只有一个：``document`` 里的产出必须摊平，否则恢复点与摘要在不同后端各自落空。"""
        self._round("worker-A")
        rows = self.stage.ledger._read_steps(self.job_id)
        self.assertTrue(rows)
        self.assertTrue(all(row.get("output") for row in rows), [sorted(row) for row in rows])
        detail = self.stage.ledger.job(self.job_id) or {}
        done = [row for row in detail["steps"] if row["status"] == "done"]
        pending = [row for row in detail["steps"] if row["status"] == "pending"]
        self.assertEqual(len(done), len(contracts.SUPERVISOR_ROLES), detail["steps"])
        self.assertTrue(all(str(row["output_summary"]) for row in done), done)
        self.assertTrue(all(row["updated_at"] for row in done), done)
        self.assertTrue(all(row["output_summary"] is None and row["updated_at"] is None for row in pending), pending)


class TriggerAndClockTests(unittest.TestCase):
    """模拟时钟三档优先级 + Worker 侧混合触发：页面带不进时刻，重跑不重复开批。"""

    def setUp(self) -> None:
        self.stage = Stage()

    def test_clock_priority_is_env_then_offline_cli_then_wall(self) -> None:
        env = dataclasses.replace(Settings.from_env(), demo_clock="2026-12-25T00:00:00+00:00")
        moment, source = clock.current_moment(env, self.stage.ledger)
        self.assertEqual(source, "env:ONTOLOGY_DEMO_CLOCK")
        self.assertEqual(moment, datetime(2026, 12, 25, tzinfo=timezone.utc))
        written = clock.advance_clock(self.stage.ledger, MOMENT + timedelta(days=9))
        stored_moment, stored_source = clock.current_moment(self.stage.settings, self.stage.ledger)
        self.assertEqual(stored_source, "offline-cli:scheduler.setting.clock")
        self.assertEqual(written["source"], "offline-cli:scheduler-tick --at")
        self.assertEqual(stored_moment, MOMENT + timedelta(days=9))
        bare = InMemorySchedulerLedger.from_seed(self.stage.seed, writer=True)
        wall_moment, wall_source = clock.current_moment(dataclasses.replace(Settings.from_env(), demo_clock=""), bare)
        self.assertEqual(wall_source, "wall-clock")
        self.assertIsNotNone(wall_moment.tzinfo)

    def test_regular_batch_needs_trajectories_or_seven_days(self) -> None:
        # 6 天 23 小时且轨迹未达阈值：两条腿都不该开批。
        held = clock.plan_triggers(self.stage.ledger, moment=MOMENT + timedelta(days=contracts.DAYS_THRESHOLD - 1, hours=23)).as_dict()
        self.assertFalse(held["regular_batch"]["due"])
        total = int(self.stage.ledger.checkpoint().get("total_valid_trajectories") or 0)
        room = contracts.TRAJECTORY_THRESHOLD - total
        self.stage.ledger.add_trajectories({"operations": room - 1}, moment=MOMENT)
        short = clock.plan_triggers(self.stage.ledger, moment=MOMENT).as_dict()["regular_batch"]
        self.assertFalse(short["due"] or short["by_trajectory"], short["reason"])
        # 补齐到 30 条：由轨迹计数开批，时间腿仍未达。
        self.stage.ledger.add_trajectories({"operations": 1}, moment=MOMENT)
        by_count = clock.plan_triggers(self.stage.ledger, moment=MOMENT).as_dict()["regular_batch"]
        self.assertTrue(by_count["due"] and by_count["by_trajectory"] and not by_count["by_time"])
        # 满 7 天：换一块干净的舞台，只由时间腿开批。
        fresh = Stage()
        almost = clock.plan_triggers(fresh.ledger, moment=MOMENT + timedelta(days=contracts.DAYS_THRESHOLD - 1, hours=23)).as_dict()["regular_batch"]
        self.assertFalse(almost["due"] or almost["by_time"])
        by_time = clock.plan_triggers(fresh.ledger, moment=MOMENT + timedelta(days=contracts.DAYS_THRESHOLD)).as_dict()["regular_batch"]
        self.assertTrue(by_time["due"] and by_time["by_time"])

    def test_worker_fires_due_events_once(self) -> None:
        plan = clock.plan_triggers(self.stage.ledger, moment=MOMENT).as_dict()
        due = sorted(str(row["event_id"]) for row in plan["high_priority_events"] if row["due"])
        self.assertTrue(due)
        first = supervisor.fire_triggers(self.stage.settings, self.stage.ledger, moment=MOMENT, worker="test-worker")
        self.assertEqual(sorted(str(item["event_id"]) for item in first["fired"]), due)
        self.assertFalse(any(item["replayed"] for item in first["fired"]))
        second = supervisor.fire_triggers(self.stage.settings, self.stage.ledger, moment=MOMENT + timedelta(minutes=5), worker="test-worker")
        self.assertTrue(all(item["replayed"] for item in second["fired"]))
        self.assertEqual(len(self.stage.ledger.jobs(limit=50)), len(due))
        actor = str(dict((self.stage.ledger.job(str(first["fired"][0]["job_id"])) or {}).get("triggered_by") or {}).get("subject") or "")
        self.assertTrue(actor.startswith("worker:"))

    def _budget_breaker_stage(self) -> Stage:
        stage = Stage(moment=MOMENT + timedelta(days=contracts.DAYS_THRESHOLD))
        stage.ledger.write_settings({"budget": {**dict(stage.ledger.budget()), "tokens_spent": contracts.MONTHLY_TOKEN_LIMIT}}, moment=stage.moment)
        return stage

    def test_worker_skips_regular_when_breaker_holds(self) -> None:
        stage = self._budget_breaker_stage()
        fired = supervisor.fire_triggers(stage.settings, stage.ledger, moment=stage.moment, worker="test-worker")
        self.assertEqual([str(item["kind"]) for item in fired["skipped"]], ["regular_batch"])
        self.assertEqual([str(item["kind"]) for item in fired["fired"]], ["high_priority_event"] * len(fired["fired"]))
        self.assertEqual([row["kind"] for row in stage.ledger.jobs(limit=50)], ["high_priority_event"] * len(fired["fired"]))

    def test_monthly_budget_rolls_with_the_server_clock(self) -> None:
        """熔断是"月度"的：模拟时钟跨月才结转，同月内不重复清零。"""
        stage = self._budget_breaker_stage()
        self.assertTrue(stage.ledger.budget()["paused_regular"])
        same_month = supervisor.fire_triggers(stage.settings, stage.ledger, moment=stage.moment + timedelta(hours=6), worker="test-worker")
        self.assertIsNone(same_month["budget_cycle"], "同月内的 tick 不得动预算")
        self.assertTrue(stage.ledger.budget()["paused_regular"])
        next_cycle = stage.moment.replace(year=stage.moment.year + 1, month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
        rolled = supervisor.fire_triggers(stage.settings, stage.ledger, moment=next_cycle, worker="test-worker")
        self.assertEqual([str(item["kind"]) for item in rolled["skipped"] if item["kind"] == "regular_batch"], [])
        after = stage.ledger.budget()
        self.assertEqual(after["cycle"], next_cycle.astimezone(timezone.utc).strftime("%Y-%m"))
        self.assertEqual(int(after["tokens_spent"]), 0)
        self.assertFalse(after["paused_regular"])
        again = supervisor.fire_triggers(stage.settings, stage.ledger, moment=next_cycle + timedelta(hours=1), worker="test-worker")
        self.assertIsNone(again["budget_cycle"], "结转只发生一次")


    def test_tick_reports_its_trigger_verdicts(self) -> None:
        result = supervisor.tick(self.stage.settings, self.stage.ledger, worker="test-tick", moment=MOMENT, batch=2, release_ledger=self.stage.release)
        self.assertEqual(sorted(result["triggers"]), ["budget_cycle", "fired", "skipped"])
        self.assertGreaterEqual(result["claimed"], 1)
        self.assertEqual(result["queue"]["queued"], len(self.stage.ledger.jobs(status=("queued",), limit=200)))


class ApprovalAndRollbackTests(unittest.TestCase):
    """双 Owner 分域签批与 5 分钟内实测回滚：签批只抬任务状态，放量与回滚都落在同一份发布账本。"""

    def setUp(self) -> None:
        self.stage = Stage()
        self.job_id = self.stage.park_roi_job()

    def test_only_the_mapped_domain_authority_may_sign(self) -> None:
        """签批权按域落到 Owner 地图上：跨域冒签与无关角色都被挡在写库之前。"""
        row_before = self.stage.ledger.job(self.job_id) or {}
        revision_before = int(row_before["revision"])
        self.assertEqual(
            [str(item.get("domain")) for item in row_before.get("approvals") or []],
            ["operations", "workforce"],
            "必签域在一张未签时也必须出现在清单里（pending 占位），否则审批台渲染不出可点的两行",
        )
        self.assertTrue(
            all(item["status"] == "pending" and item["actor"] is None and item["decided_at"] is None for item in row_before["approvals"]),
            row_before["approvals"],
        )
        for domain in ("marketing", "asset"):
            with self.subTest(domain=domain):
                with self.assertRaises(SchedulerForbidden):
                    self.stage.approve(self.job_id, domain, f"owner-signs-{domain}", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        with self.assertRaises(SchedulerForbidden):
            # 员工360 可由治理签批人代签，经营360 只认口径权威 Owner：反向冒签必须被挡。
            self.stage.approve(self.job_id, "operations", "governance-signs-operations", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        with self.assertRaises(SchedulerForbidden):
            self.stage.approve(self.job_id, "workforce", "release-manager-signs", actor=_release_manager(), roles=[RELEASE_MANAGER])
        row_after = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(int(row_after["revision"]), revision_before, "越权签批不得推进任务状态")
        self.assertEqual(
            [str(item.get("domain")) for item in row_after.get("approvals") or []],
            ["operations", "workforce"],
        )
        self.assertTrue(all(item["status"] == "pending" for item in row_after["approvals"]))
        gate = contracts.approval_gate(row_after, [])
        self.assertEqual(sorted(gate["required_domains"]), ["operations", "workforce"])
        self.assertFalse(gate["ready"])

    def test_stale_revision_is_conflict(self) -> None:
        with self.assertRaises(SchedulerConflict):
            self.stage.approve(self.job_id, "operations", "sign-stale", actor=_owner(), roles=[AUTHORITATIVE_OWNER], expected_revision=99)

    def test_illegal_decision_is_invalid(self) -> None:
        with self.assertRaises(SchedulerInvalid):
            self.stage.approve(self.job_id, "operations", "sign-maybe", actor=_owner(), roles=[AUTHORITATIVE_OWNER], decision="maybe")

    def test_contract_decision_spellings_normalise_to_the_stored_pair(self) -> None:
        """共享契约收 approve/reject，落账与审计只留 approved/rejected 一种写法。"""
        _signed, replayed = self.stage.approve(self.job_id, "operations", "sign-approve-spelling", actor=_owner(), roles=[AUTHORITATIVE_OWNER], decision="approve")
        self.assertFalse(replayed)
        after_first = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(
            {str(item["domain"]): str(item["status"]) for item in after_first["approvals"]},
            {"operations": "approved", "workforce": "pending"},
        )
        self.assertEqual(
            [str(row["action"]) for row in self.stage.ledger.audits(self.job_id) if str(row.get("action") or "").startswith("approval:")],
            ["approval:approved"],
        )
        rejected, _second = self.stage.approve(self.job_id, "workforce", "sign-reject-spelling", actor=_governance(), roles=[GOVERNANCE_APPROVER], decision="reject")
        self.assertEqual(rejected["status"], "failed", "否决应把任务落到终态，而不是留在待审批")
        after_reject = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(
            {str(item["domain"]): str(item["status"]) for item in after_reject["approvals"]},
            {"operations": "approved", "workforce": "rejected"},
        )
        actions = [str(row["action"]) for row in self.stage.ledger.audits(self.job_id) if str(row.get("action") or "").startswith("approval:")]
        self.assertIn("approval:rejected", actions)
        self.assertTrue(all(isinstance(item["actor"], str) for item in after_reject["approvals"] if item["actor"] is not None), after_reject["approvals"])

    def test_second_sign_in_same_domain_is_conflict(self) -> None:
        self.stage.approve(self.job_id, "operations", "sign-first", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        with self.assertRaises(SchedulerConflict):
            self.stage.approve(self.job_id, "operations", "sign-again", actor=_owner(), roles=[AUTHORITATIVE_OWNER])

    def test_dual_owner_lifts_the_gate_but_not_the_traffic(self) -> None:
        self.stage.approve(self.job_id, "operations", "sign-ops", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        half = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(half["status"], "awaiting_approval", "只签一个域时仍停在待审批")
        self.assertEqual(
            [(str(item["domain"]), str(item["status"])) for item in half.get("approvals") or []],
            [("operations", "approved"), ("workforce", "pending")],
        )
        signed = next(item for item in half["approvals"] if item["domain"] == "operations")
        self.assertIsInstance(signed["actor"], str, "actor 契约是 string|null，不能落成对象")
        self.assertIsInstance(signed["reason"], str)
        self.stage.approve(self.job_id, "workforce", "sign-hr", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        row = self.stage.ledger.job(self.job_id) or {}
        gate = dict(row.get("approval_gate") or {})
        self.assertEqual(sorted(gate["approved_domains"]), ["operations", "workforce"])
        self.assertTrue(gate["ready"])
        self.assertEqual(row["status"], "canary_observing")
        # 灰度未真正开跑时对前端是 null：计划只走附加键 canary_plan，避免把 0% 当成已放量。
        self.assertIsNone(row["canary"])
        canary = dict(row.get("canary_plan") or {})
        # 在线签批不碰流量：10% 灰度由离线 release_controller 节点落地。
        self.assertEqual(int(canary.get("planned_weight_percent") or -1), contracts.CANARY_WEIGHT_PERCENT)
        release_row = self.stage.release.get(release_bridge.canary_release_id(self.stage.release.rows()) or str(row.get("release_bundle_id") or "")) or {}
        self.assertIn(str(release_row.get("status") or ""), ("canary", "stable"))

    def test_blocked_canary_landing_fails_after_bounded_retries(self) -> None:
        """发布账本不接受候选时：有界重试后终态失败，note 不逐 tick 复读。"""
        self.stage.approve(self.job_id, "operations", "block-sign-ops", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        self.stage.approve(self.job_id, "workforce", "block-sign-hr", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        row = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(row["status"], "canary_observing")
        candidate = str(row.get("release_bundle_id") or "")
        self.assertTrue(candidate)
        for item in self.stage.release.release_rows:
            if str(item.get("id")) == candidate:
                item["status"] = "rolled_back"  # 演示阶梯已被回滚：账本不再接受放量
                item["weight_percent"] = 0
        before = [str(item) for item in row.get("notes") or []]
        for offset in range(contracts.CANARY_LANDING_BLOCK_LIMIT + 2):
            supervisor.advance_job(
                self.stage.settings,
                self.stage.ledger,
                self.job_id,
                worker="test-worker",
                moment=self.stage.moment + timedelta(minutes=5 * (offset + 1)),
                release_ledger=self.stage.release,
            )
            if (self.stage.ledger.job(self.job_id) or {}).get("status") == "failed":
                break
        after = self.stage.ledger.job(self.job_id) or {}
        self.assertEqual(after["status"], "failed", "受阻到上限必须落到终态，不能卡在灰度观察里空转")
        added = [str(item) for item in after.get("notes") or [] if str(item) not in before]
        self.assertEqual(len(added), contracts.CANARY_LANDING_BLOCK_LIMIT, added)
        self.assertEqual(len(added), len(set(added)), "同一原因每 tick 只留一条 note")
        self.assertIn("受控终止", added[-1])
        self.assertIsNone(after["canary"], "从未放量成功，对前端仍是 null")
        blocked = dict((after.get("canary_plan") or {}).get("blocked") or {})
        self.assertEqual(blocked.get("stage"), "canary")
        self.assertEqual(blocked.get("status"), "exhausted")
        self.assertEqual(int(blocked.get("ticks") or 0), contracts.CANARY_LANDING_BLOCK_LIMIT)
        actions = [str(step.get("idempotency_key") or "") for step in after.get("steps") or [] if str(step.get("role")) == "release_controller"]
        self.assertEqual(len(actions), len(set(actions)), "重试必须换键，不能靠反复覆写同一行掩盖失败")

    def test_rollback_needs_release_authority(self) -> None:
        rows = self.stage.release.rows()
        candidate = release_bridge.canary_release_id(rows) or release_bridge.active_release_id(rows)
        with self.assertRaises(ReleaseForbidden):
            release_bridge.run_rollback(
                self.stage.settings,
                self.stage.ledger,
                RollbackRequest(
                    release_id=candidate,
                    reason="越权演练",
                    expected_revision=int((self.stage.release.get(candidate) or {}).get("revision") or 0),
                ),
                actor=_actor("demo-operator", OPERATOR),
                roles=[OPERATOR],
                idempotency_key="rollback-forbidden",
                moment=self.stage.moment,
                release_ledger=self.stage.release,
            )

    def test_measured_rollback_returns_traffic_to_the_old_bundle_once(self) -> None:
        self.stage.approve(self.job_id, "operations", "sign-ops-2", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        self.stage.approve(self.job_id, "workforce", "sign-hr-2", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        supervisor.advance_job(self.stage.settings, self.stage.ledger, self.job_id, worker="test-worker", moment=self.stage.moment + timedelta(hours=1), release_ledger=self.stage.release)
        rows = self.stage.release.rows()
        candidate = release_bridge.canary_release_id(rows)
        self.assertTrue(candidate, "晋升前应先有 10% 灰度")
        revision = int((self.stage.release.get(candidate) or {}).get("revision") or 0)
        payload = release_bridge.run_rollback(
            self.stage.settings,
            self.stage.ledger,
            RollbackRequest(job_id=self.job_id, release_id=candidate, reason="演练回滚", expected_revision=revision),
            actor=_release_manager(),
            roles=[RELEASE_MANAGER],
            idempotency_key="rollback-measured",
            moment=self.stage.moment + timedelta(hours=2),
            release_ledger=self.stage.release,
        )
        self.assertIsInstance(payload["rollback_duration_ms"], int)
        self.assertGreaterEqual(payload["rollback_duration_ms"], 0)
        self.assertGreaterEqual(payload["rollback_duration_us"], 1)
        self.assertTrue(payload["within_sla"])
        self.assertLess(payload["rollback_duration_ms"], payload["sla_seconds"] * 1000)
        self.assertTrue(payload["effective_back_to_baseline"])
        self.assertEqual(str(payload["routing_after"]["serving_release_id"]), str(self.stage.boot["release_binding"]["baseline_release_id"]))
        after = {str(row["id"]): row for row in self.stage.release.rows()}
        self.assertEqual(int(after[candidate]["weight_percent"]), 0)
        self.assertEqual(str(after[candidate]["status"]), "rolled_back")
        self.assertEqual(str((self.stage.ledger.job(self.job_id) or {})["status"]), "rolled_back")
        # 契约六键：release 是恢复服役的那一行，previous_release_id 是被撤下的灰度包。
        release_row = payload["release"]
        self.assertEqual(str(release_row["release_id"]), str(payload["routing_after"]["serving_release_id"]))
        self.assertEqual(str(release_row["status"]), "stable")
        self.assertEqual(int(release_row["weight_percent"]), 100)
        self.assertEqual(str(payload["previous_release_id"]), str(candidate))
        self.assertIsInstance(payload["rollback_duration_ms"], int)
        self.assertTrue(str(payload["audit_id"]), "回滚审计号必须可追溯")
        replay = release_bridge.run_rollback(
            self.stage.settings,
            self.stage.ledger,
            RollbackRequest(job_id=self.job_id, release_id=candidate, reason="演练回滚", expected_revision=revision),
            actor=_release_manager(),
            roles=[RELEASE_MANAGER],
            idempotency_key="rollback-measured",
            moment=self.stage.moment + timedelta(hours=3),
            release_ledger=self.stage.release,
        )
        self.assertTrue(replay["replayed"])
        # 重放复用首次实测：第二次"回滚很快"是伪造的数字。
        self.assertEqual(replay["rollback_duration_us"], payload["rollback_duration_us"])
        self.assertEqual(replay["rollback_duration_ms"], payload["rollback_duration_ms"])
        self.assertEqual(replay["audit_id"], payload["audit_id"])
        rollbacks = [row for row in self.stage.ledger.audits(self.job_id, limit=40) if str(row.get("action")) == "release:rollback"]
        self.assertEqual(len(rollbacks), 1)

    def test_second_job_joining_the_same_rung_writes_no_second_decision(self) -> None:
        """阶梯已在目标态时，第二枚任务复用现状：重复的 rollout 决策会让"只生效一次"失真。"""
        stage = Stage()
        rows = stage.release.rows()
        candidate = release_bridge.canary_release_id(rows) or str(rows[0]["id"])

        def promote(job_id: str) -> dict:
            return supervisor.apply_release_step(
                stage.settings,
                stage.ledger,
                {"id": job_id, "release_bundle_id": candidate, "tenant": "T_ACME"},
                action="promote",
                worker=job_id,
                moment=stage.moment,
                reason="自检晋升",
                release_ledger=stage.release,
            )

        def decisions() -> list[str]:
            return [str(entry.get("action") or "") for row in stage.release.rows() for entry in (row.get("decisions") or [])]

        first = promote("sjob-ladder-a")
        self.assertFalse(first["already_in_state"])
        self.assertEqual(decisions().count("rollout:100"), 1)
        second = promote("sjob-ladder-b")
        self.assertTrue(second["already_in_state"])
        self.assertTrue(second["replayed"])
        self.assertEqual(decisions().count("rollout:100"), 1, "join 同一晋升不应补写第二条发布决策")
        self.assertLessEqual(int(second["weights_sum_percent"]), 100)


class HttpSurfaceTests(unittest.TestCase):
    """``/api/scheduler`` 七接口：401/403/404/409/422 语义、在线面不执行、页面与账本同源。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.stage = Stage()
        cls.settings = cls.stage.settings
        app.state.settings = cls.settings
        app.state.store = build_store(cls.settings)
        app.state.scheduler = cls.stage.ledger
        app.state.releases = cls.stage.release
        cls.client = TestClient(app)

    def header(self, role: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {mint(self.settings, role)}"}

    def post(self, path: str, role: str, body: Mapping[str, Any], key: str | None):
        headers = self.header(role)
        if key is not None:
            headers["Idempotency-Key"] = key
        return self.client.post(path, json=dict(body), headers=headers)

    def test_missing_and_forged_credentials_are_401(self) -> None:
        for path in ("/api/scheduler/overview", "/api/scheduler/jobs", "/api/scheduler/versions"):
            with self.subTest(path=path):
                self.assertEqual(self.client.get(path).status_code, 401)
                self.assertEqual(self.client.get(path, headers={"Authorization": "Bearer forged"}).status_code, 401)

    def test_other_tenant_is_403_before_any_ledger_read(self) -> None:
        for path in ("/api/scheduler/overview", "/api/scheduler/jobs", "/api/scheduler/versions"):
            with self.subTest(path=path):
                response = self.client.get(path, headers=self.header(TENANT_B_OPERATOR))
                self.assertEqual(response.status_code, 403)

    def test_unknown_job_is_404(self) -> None:
        self.assertEqual(self.client.get("/api/scheduler/jobs/sjob-nope", headers=self.header(RELEASE_MANAGER)).status_code, 404)

    def test_illegal_inputs_are_422(self) -> None:
        cases = (
            ("missing idempotency key", self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "regular_batch"}, None)),
            ("unknown kind", self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "vibes"}, "http-kind")),
            ("drop without domain", self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "high_priority_event", "event_type": "accuracy_drop", "accuracy_drop_pp": 9.0}, "http-domain")),
            ("smuggled clock", self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "regular_batch", "at": "2026-11-12T00:00:00+00:00"}, "http-clock")),
            ("bad status filter", self.client.get("/api/scheduler/jobs?status=whatever", headers=self.header(RELEASE_MANAGER))),
            ("limit out of range", self.client.get("/api/scheduler/jobs?limit=999", headers=self.header(RELEASE_MANAGER))),
        )
        for label, response in cases:
            with self.subTest(case=label):
                self.assertEqual(response.status_code, 422, response.text)

    def test_accepted_trigger_only_queues_and_executes_nothing(self) -> None:
        response = self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "high_priority_event", "event_type": "ddl_change", "domain": "asset"}, "http-accept")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        job = body["job"]
        self.assertEqual(job["status"], "queued")
        self.assertEqual(job["round_count"], 0)
        self.assertEqual(job["tokens_spent"], 0)
        decision = body["decision"]
        self.assertTrue(decision["accepted"], decision)
        self.assertEqual(decision["priority"], "high")
        self.assertTrue(decision["checks"]["due"])
        detail = self.client.get(f"/api/scheduler/jobs/{job['id']}", headers=self.header(RELEASE_MANAGER)).json()
        # 详情按七角色给出节点槽位：受理态全是 pending 空槽，说明 POST 只登记、没有跑过任何节点。
        self.assertEqual([row["role"] for row in detail["steps"]], list(contracts.SUPERVISOR_ROLES))
        self.assertTrue(all(row["status"] == "pending" and int(row["attempts"] or 0) == 0 for row in detail["steps"]), detail["steps"])
        self.assertEqual(self.stage.ledger.charges(job["id"]), [])
        self.assertIn("scheduler-worker", body["next"])

    def test_idempotent_repost_returns_the_same_job(self) -> None:
        first = self.post("/api/scheduler/triggers", RELEASE_MANAGER, {"kind": "regular_batch"}, "http-repeat").json()
        again = self.post("/api/scheduler/triggers", RELEASE_MANAGER, {"kind": "regular_batch"}, "http-repeat")
        self.assertTrue(again.json()["replayed"])
        self.assertEqual(again.json()["job"]["id"], first["job"]["id"])

    def test_cross_identity_key_reuse_is_403_and_leaks_nothing(self) -> None:
        mine = self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "regular_batch"}, "http-cross").json()
        other = self.post("/api/scheduler/triggers", GOVERNANCE_APPROVER, {"kind": "regular_batch"}, "http-cross")
        self.assertEqual(other.status_code, 403, other.text)
        self.assertNotIn(mine["job"]["id"], other.text)

    def test_same_key_other_body_is_409(self) -> None:
        self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "regular_batch"}, "http-conflict")
        swapped = self.post("/api/scheduler/triggers", AUTHORITATIVE_OWNER, {"kind": "high_priority_event", "event_type": "ddl_change", "domain": "asset"}, "http-conflict")
        self.assertEqual(swapped.status_code, 409, swapped.text)

    def test_overview_is_the_same_projection_the_cli_reads(self) -> None:
        body = self.client.get("/api/scheduler/overview", headers=self.header(AUTHORITATIVE_OWNER)).json()
        direct = overview_projection(self.settings, self.stage.ledger, roles=[AUTHORITATIVE_OWNER], release_ledger=self.stage.release)
        self.assertEqual(body["clock"]["source"], direct["clock"]["source"])
        self.assertEqual(body["queue"]["jobs"], direct["queue"]["jobs"])
        self.assertEqual(body["budget"]["ratio"], direct["budget"]["ratio"])
        self.assertEqual([row["role"] for row in body["supervisor"]["roles"]], list(contracts.SUPERVISOR_ROLES))
        boundary = body["credential_boundary"]
        self.assertFalse(boundary["ledger_identity"].startswith("offline"), boundary["ledger_identity"])
        self.assertTrue(any("扣费" in item for item in boundary["worker_only"]))
        self.assertIn("不接受调用方自带时刻", body["clock"]["controlled_by"])

    def test_overview_carries_the_shared_http_contract_keys(self) -> None:
        """首屏契约五组键/类型钉死在这里：页面不再按拼写猜数（tokens_spent vs tokens_used）。"""
        body = self.client.get("/api/scheduler/overview", headers=self.header(AUTHORITATIVE_OWNER)).json()
        self.assertEqual(body["clock_now"], body["clock"]["value"], "任何小时数派生都只能以顶层 clock_now 为零点")

        budget = body["budget"]
        for key, expected in (("monthly_token_limit", contracts.MONTHLY_TOKEN_LIMIT), ("warning_threshold", contracts.BUDGET_WARNING_RATIO), ("max_rounds", contracts.MAX_ROUNDS)):
            self.assertEqual(budget[key], expected, key)
        self.assertEqual(budget["tokens_used"], budget["tokens_spent"])
        self.assertAlmostEqual(float(budget["usage_ratio"]), float(budget["ratio"]), places=6)
        self.assertIsInstance(budget["warning_active"], bool)
        self.assertIsInstance(budget["paused_regular"], bool)
        self.assertEqual(budget["warning_active"], float(budget["usage_ratio"]) >= contracts.BUDGET_WARNING_RATIO)

        triggers = body["triggers"]
        self.assertEqual(triggers["trajectory_threshold"], contracts.TRAJECTORY_THRESHOLD)
        self.assertEqual(triggers["days_threshold"], contracts.DAYS_THRESHOLD)
        self.assertEqual(triggers["accuracy_drop_threshold_pp"], contracts.ACCURACY_DROP_PP_THRESHOLD)
        self.assertIsInstance(triggers["trajectories_since_checkpoint"], int)
        self.assertIsInstance(triggers["days_since_checkpoint"], (int, float))

        assets = body["eval_assets"]
        self.assertIsInstance(assets["total_questions"], int)
        self.assertEqual(sorted(assets["domains"]), sorted(contracts.BUSINESS_DOMAINS))
        self.assertEqual(sum(int(row["questions"]) for row in assets["domains"].values()), int(assets["total_questions"]))
        for domain, row in assets["domains"].items():
            self.assertEqual(row["label"], contracts.DOMAIN_LABELS[domain], domain)
            self.assertIsInstance(row["questions"], int, domain)

        age = body["age_evaluation"]
        self.assertIsInstance(age["evaluated"], bool)
        self.assertEqual(age["threshold_hops"], contracts.AGE_THRESHOLD_HOPS)
        self.assertTrue(age["max_observed_hops"] is None or isinstance(age["max_observed_hops"], int), age["max_observed_hops"])
        self.assertTrue(age["recommendation"] is None or isinstance(age["recommendation"], str))
        self.assertTrue(age["rationale"] is None or isinstance(age["rationale"], str))

        permissions = body["permissions"]
        self.assertEqual(sorted(permissions), ["approvable_domains", "can_rollback", "can_trigger"])
        self.assertTrue(permissions["can_trigger"])
        self.assertTrue(permissions["can_rollback"])
        self.assertEqual(set(permissions["approvable_domains"]), {"operations", "workforce"})
        self.assertTrue(set(permissions["approvable_domains"]) <= set(contracts.BUSINESS_DOMAINS))
        as_governance = self.client.get("/api/scheduler/overview", headers=self.header(GOVERNANCE_APPROVER)).json()
        self.assertEqual(set(as_governance["permissions"]["approvable_domains"]), {"marketing", "workforce", "asset"})
        self.assertFalse(as_governance["permissions"]["can_rollback"])
        self.assertEqual(as_governance["clock_now"], as_governance["clock"]["value"], "两份视图的零点都只能取自同一份服务端时钟")

    def test_job_detail_carries_the_shared_http_contract_keys(self) -> None:
        """任务详情契约：节点七键、签批 actor 是 string|null、灰度未开跑是 null、notes 是纯字符串。"""
        stage = Stage(moment=MOMENT + timedelta(days=4))
        job_id = stage.park_roi_job("http-detail-contract")
        app.state.scheduler = stage.ledger
        app.state.releases = stage.release
        try:
            body = self.client.get(f"/api/scheduler/jobs/{job_id}", headers=self.header(RELEASE_MANAGER)).json()
            for key in ("id", "kind", "status", "revision", "steps", "approvals", "approval_gate", "canary", "canary_plan", "l4_dag", "cross_domain_alignment", "notes"):
                self.assertIn(key, body, sorted(body))
            self.assertEqual([row["role"] for row in body["steps"]], list(contracts.SUPERVISOR_ROLES))
            for row in body["steps"]:
                self.assertTrue({"role", "status", "attempt", "idempotency_key", "input_summary", "output_summary", "updated_at"} <= set(row), row)
                self.assertIsInstance(row["attempt"], int, row)
                for key in ("input_summary", "output_summary", "updated_at"):
                    self.assertTrue(row[key] is None or isinstance(row[key], str), (key, row[key]))
            self.assertIsNone(body["canary"], "灰度未开始时对契约必须是 null，不是半填对象")
            self.assertEqual(
                [(row["domain"], row["status"], row["actor"]) for row in body["approvals"]],
                [("operations", "pending", None), ("workforce", "pending", None)],
            )
            for row in body["approvals"]:
                self.assertTrue(row["required_role"], row)
                self.assertTrue(row["decided_at"] is None or isinstance(row["decided_at"], str), row)
            self.assertIsInstance(body["notes"], list)
            self.assertTrue(all(isinstance(item, str) for item in body["notes"]), body["notes"])
            self.assertFalse(any(item.startswith("[") or "', '" in item for item in body["notes"]), body["notes"])
            alignment = body["cross_domain_alignment"]
            self.assertEqual(sorted(alignment["domains"]), ["operations", "workforce"])
            self.assertIsInstance(alignment["time_grain"], str, alignment)
            self.assertTrue(alignment["time_grain"])
            self.assertIsInstance(alignment["org_scope_aligned"], bool)
            self.assertTrue(alignment["org_scope_aligned"])
            self.assertGreaterEqual(len(alignment["regions"]), 2, alignment)
            self.assertTrue(all(isinstance(item, str) for item in alignment["regions"]))
            dag_row = body["l4_dag"]
            self.assertIsNotNone(dag_row)
            self.assertIsInstance(dag_row["validated"], bool)
            self.assertTrue(dag_row["validated"])
            self.assertTrue(dag_row["operators"] and dag_row["nodes"])
            # 签齐后 Worker 落地灰度：canary 从 null 变成六个契约键齐全的对象，且以 clock_now 为零点。
            stage.approve(job_id, "operations", "http-sign-ops-4", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
            stage.approve(job_id, "workforce", "http-sign-hr-4", actor=_governance(), roles=[GOVERNANCE_APPROVER])
            supervisor.advance_job(stage.settings, stage.ledger, job_id, worker="test-worker", moment=stage.moment + timedelta(hours=1), release_ledger=stage.release)
            started = self.client.get(f"/api/scheduler/jobs/{job_id}", headers=self.header(RELEASE_MANAGER)).json()
            canary = started["canary"]
            self.assertIsNotNone(canary, "Worker 已写 started_at，页面要能看到在飞的灰度")
            self.assertTrue(
                {"release_id", "weight_percent", "started_at", "observe_hours_required", "observe_hours_elapsed", "ready_to_promote"} <= set(canary),
                sorted(canary),
            )
            for key in ("release_id", "started_at"):
                self.assertIsInstance(canary[key], str, canary)
            self.assertEqual(int(canary["weight_percent"]), contracts.CANARY_WEIGHT_PERCENT)
            self.assertIsInstance(canary["observe_hours_required"], (int, float))
            self.assertIsInstance(canary["observe_hours_elapsed"], (int, float))
            self.assertGreaterEqual(canary["observe_hours_elapsed"], 0)
            self.assertIsInstance(canary["ready_to_promote"], bool)
        finally:
            app.state.scheduler = self.stage.ledger
            app.state.releases = self.stage.release

    def test_versions_share_the_version_center_ledger(self) -> None:
        body = self.client.get("/api/scheduler/versions", headers=self.header(RELEASE_MANAGER)).json()
        rows = self.stage.release.rows()
        stable = next(row for row in rows if str(row.get("status")) == "stable")
        self.assertEqual(body["active_release_id"], str(stable["id"]))
        self.assertIn("release_center.ledger", body["source"])
        self.assertLessEqual(int(body["weights_sum_percent"]), 100)
        self.assertTrue(body["routing"]["serving_release_id"])
        # 契约键 history 与既有诊断键 versions 出自同一份投影，不是两套状态。
        self.assertEqual(body["history"], body["versions"])
        for item in body["versions"]:
            self.assertEqual(item["is_candidate"], item["release_id"] == body["candidate_release_id"])
            for key in ("release_id", "ontology_version", "harness_version", "model_version", "status"):
                self.assertIsInstance(item[key], str, (key, item))
            self.assertIsInstance(item["weight_percent"], int, item)
            self.assertIsInstance(item["revision"], int, item)
            self.assertIsInstance(item["can_rollback"], bool, item)
            self.assertIsInstance(item["domains"], list, item)
            self.assertTrue(item["updated_at"] is None or isinstance(item["updated_at"], str), item)
        self.assertTrue(
            [item["release_id"] for item in body["history"] if item["can_rollback"]],
            "版本中心里至少要有一行可撤下，否则回滚入口是死的",
        )
        for item in body["history"]:
            if item["can_rollback"]:
                self.assertTrue(item["rollback_target_release_id"], item)

    def test_active_release_id_is_null_without_a_serving_bundle(self) -> None:
        """没有在服务态的稳定发布包时 active_release_id 走 null，而不是空串——前端据此判空。"""
        rows = [{**row, "status": "rolled_back", "weight_percent": 0} for row in self.stage.release.rows()]
        self.assertFalse(release_bridge.active_release_id(rows))
        body = release_bridge.versions_projection(
            self.stage.settings,
            self.stage.ledger,
            roles=[RELEASE_MANAGER],
            release_ledger=_SnapshotReleaseLedger(rows),
        )
        self.assertIsNone(body["active_release_id"])
        self.assertTrue(body["history"], "撤下所有发布包不应抹掉整张版本历史")
        self.assertEqual(body["history"], body["versions"])

    def test_approve_requires_the_owning_domain_and_a_current_revision(self) -> None:
        stage = Stage(moment=MOMENT + timedelta(days=1))
        job_id = stage.park_roi_job("http-roi-job")
        app.state.scheduler = stage.ledger
        app.state.releases = stage.release
        try:
            pending = self.client.get(f"/api/scheduler/jobs/{job_id}", headers=self.header(AUTHORITATIVE_OWNER)).json()
            self.assertEqual(
                [(str(row["domain"]), str(row["status"]), row["actor"]) for row in pending["approvals"]],
                [("operations", "pending", None), ("workforce", "pending", None)],
                "一张未签时也要给出两行 pending，否则审批台拿不到可点的入口",
            )
            self.assertIsNone(pending["canary"], "灰度未开跑时对契约是 null，不是半填的对象")
            missing_key = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, {"domain": "operations", "decision": "approve", "reason": "缺幂等键", "expected_revision": int(pending["revision"])}, None)
            self.assertEqual(missing_key.status_code, 422, missing_key.text)
            bad_decision = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, {"domain": "operations", "decision": "maybe", "reason": "非法裁决", "expected_revision": int(pending["revision"])}, "http-approve-maybe")
            self.assertEqual(bad_decision.status_code, 422, bad_decision.text)
            smuggled = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, {"domain": "operations", "decision": "approve", "reason": "自带时刻", "expected_revision": int(pending["revision"]), "decided_at": "2026-11-11T00:00:00+00:00"}, "http-approve-clock")
            self.assertEqual(smuggled.status_code, 422, smuggled.text)
            wrong = self.post(f"/api/scheduler/jobs/{job_id}/approve", GOVERNANCE_APPROVER, {"domain": "operations", "decision": "approve", "reason": "越权域", "expected_revision": int((stage.ledger.job(job_id) or {})["revision"])}, "http-approve-wrong")
            self.assertEqual(wrong.status_code, 403, wrong.text)
            stale = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, {"domain": "operations", "decision": "approve", "reason": "陈旧修订号", "expected_revision": 99}, "http-approve-stale")
            self.assertEqual(stale.status_code, 409, stale.text)
            weights_before = {str(row["id"]): int(row.get("weight_percent") or 0) for row in stage.release.rows()}
            sign_body = {"domain": "operations", "decision": "approve", "reason": "经营360 放行", "expected_revision": int((stage.ledger.job(job_id) or {})["revision"])}
            good = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, sign_body, "http-approve-ok")
            self.assertEqual(good.status_code, 200, good.text)
            self.assertFalse(good.json()["replayed"])
            gate = good.json()["approval_gate"]
            self.assertEqual(gate["approved_domains"], ["operations"])
            self.assertFalse(gate["ready"])
            job = good.json()["job"]
            self.assertEqual(job["status"], "awaiting_approval")
            self.assertEqual(
                [(str(row["domain"]), str(row["status"])) for row in job["approvals"]],
                [("operations", "approved"), ("workforce", "pending")],
            )
            self.assertEqual(
                {str(row["domain"]): row["required_role"] for row in job["approvals"]},
                {"operations": AUTHORITATIVE_OWNER, "workforce": "/".join(contracts.DOMAIN_APPROVAL_ROLES["workforce"])},
            )
            self.assertEqual(
                {str(row["id"]): int(row.get("weight_percent") or 0) for row in stage.release.rows()},
                weights_before,
                "在线签批只抬任务状态，不得改任何发布权重",
            )
            self.assertIsNone(job["canary"], "在线签批不得把灰度权重写成生效值")
            self.assertNotEqual(str((job.get("canary_plan") or {}).get("status")), "observing", "灰度生效由离线 Worker 的发布节点落账")
            self.assertEqual(int((job.get("canary_plan") or {}).get("planned_weight_percent") or -1), contracts.CANARY_WEIGHT_PERCENT)
            # 详情响应与 GET /jobs/{id} 同一份投影：签批台不需要按接口重算状态。
            again = self.client.get(f"/api/scheduler/jobs/{job_id}", headers=self.header(AUTHORITATIVE_OWNER)).json()
            self.assertEqual(again["approvals"], job["approvals"])
            self.assertEqual([row["role"] for row in again["steps"]], [row["role"] for row in job["steps"]])
            self.assertEqual(str(again["status"]), str(job["status"]))
            replay = self.post(f"/api/scheduler/jobs/{job_id}/approve", AUTHORITATIVE_OWNER, sign_body, "http-approve-ok")
            self.assertTrue(replay.json()["replayed"], "同身份同键同体重放不得再签一次")
        finally:
            app.state.scheduler = self.stage.ledger
            app.state.releases = self.stage.release

    def test_rollback_is_measured_and_replays_the_first_measurement(self) -> None:
        stage = Stage(moment=MOMENT + timedelta(days=2))
        job_id = stage.park_roi_job("http-rollback-job")
        stage.approve(job_id, "operations", "http-sign-ops", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        stage.approve(job_id, "workforce", "http-sign-hr", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        supervisor.advance_job(stage.settings, stage.ledger, job_id, worker="test-worker", moment=stage.moment + timedelta(hours=1), release_ledger=stage.release)
        candidate = release_bridge.canary_release_id(stage.release.rows())
        self.assertTrue(candidate)
        revision = int((stage.release.get(candidate) or {}).get("revision") or 0)
        app.state.scheduler = stage.ledger
        app.state.releases = stage.release
        try:
            denied = self.post("/api/scheduler/rollback", OPERATOR, {"job_id": job_id, "release_id": candidate, "reason": "无授权", "expected_revision": revision}, "http-rollback-denied")
            self.assertEqual(denied.status_code, 403, denied.text)
            first = self.post("/api/scheduler/rollback", RELEASE_MANAGER, {"job_id": job_id, "release_id": candidate, "reason": "在线一键回滚", "expected_revision": revision}, "http-rollback")
            self.assertEqual(first.status_code, 200, first.text)
            payload = first.json()["rollback"]
            self.assertIsInstance(payload["rollback_duration_ms"], int)
            self.assertTrue(payload["within_sla"])
            self.assertTrue(payload["effective_back_to_baseline"])
            self.assertEqual(payload["routing_after"]["serving_release_id"], stage.boot["release_binding"]["baseline_release_id"])
            self.assertIn("在飞会话", first.json()["next"])
            self.assertTrue(any("实测耗时" in str(note) for note in (stage.ledger.job(job_id) or {}).get("notes") or []))
            replay = self.post("/api/scheduler/rollback", RELEASE_MANAGER, {"job_id": job_id, "release_id": candidate, "reason": "在线一键回滚", "expected_revision": revision}, "http-rollback")
            self.assertTrue(replay.json()["replayed"])
            self.assertEqual(replay.json()["rollback"]["rollback_duration_us"], payload["rollback_duration_us"])
            self.assertEqual(replay.json()["rollback"]["rollback_duration_ms"], payload["rollback_duration_ms"])
            self.assertEqual(replay.json()["rollback"]["audit_id"], payload["audit_id"])
            self.assertEqual(len([row for row in stage.ledger.audits(job_id, limit=40) if str(row.get("action")) == "release:rollback"]), 1)
        finally:
            app.state.scheduler = self.stage.ledger
            app.state.releases = self.stage.release

    def test_contract_rollback_path_returns_the_restored_release(self) -> None:
        """共享契约把发布号写在路径上：与请求体路径同一动作、同一份实测耗时与审计，只是入口不同。"""
        stage = Stage(moment=MOMENT + timedelta(days=3))
        job_id = stage.park_roi_job("http-contract-rollback-job")
        stage.approve(job_id, "operations", "http-sign-ops-3", actor=_owner(), roles=[AUTHORITATIVE_OWNER])
        stage.approve(job_id, "workforce", "http-sign-hr-3", actor=_governance(), roles=[GOVERNANCE_APPROVER])
        supervisor.advance_job(stage.settings, stage.ledger, job_id, worker="test-worker", moment=stage.moment + timedelta(hours=1), release_ledger=stage.release)
        candidate = release_bridge.canary_release_id(stage.release.rows())
        self.assertTrue(candidate, "回滚前先让 Worker 落地 10% 灰度")
        revision = int((stage.release.get(candidate) or {}).get("revision") or 0)
        app.state.scheduler = stage.ledger
        app.state.releases = stage.release
        try:
            missing_key = self.post(f"/api/scheduler/versions/{candidate}/rollback", RELEASE_MANAGER, {"job_id": job_id, "reason": "缺幂等键", "expected_revision": revision}, None)
            self.assertEqual(missing_key.status_code, 422, missing_key.text)
            unknown = self.post("/api/scheduler/versions/R_ghost/rollback", RELEASE_MANAGER, {"job_id": job_id, "reason": "不存在的发布包", "expected_revision": revision}, "http-contract-rollback-ghost")
            self.assertEqual(unknown.status_code, 404, unknown.text)
            smuggled = self.post(f"/api/scheduler/versions/{candidate}/rollback", RELEASE_MANAGER, {"job_id": job_id, "reason": "自带权重", "expected_revision": revision, "weight_percent": 0}, "http-contract-rollback-weight")
            self.assertEqual(smuggled.status_code, 422, smuggled.text)
            denied = self.post(f"/api/scheduler/versions/{candidate}/rollback", OPERATOR, {"job_id": job_id, "reason": "无授权", "expected_revision": revision}, "http-contract-rollback-denied")
            self.assertEqual(denied.status_code, 403, denied.text)
            body = {"job_id": job_id, "reason": "契约路径一键回滚", "expected_revision": revision}
            first = self.post(f"/api/scheduler/versions/{candidate}/rollback", RELEASE_MANAGER, body, "http-contract-rollback")
            self.assertEqual(first.status_code, 200, first.text)
            out = first.json()
            self.assertFalse(out["replayed"])
            self.assertIsInstance(out["rollback_duration_ms"], int)
            self.assertGreaterEqual(out["rollback_duration_ms"], 0)
            self.assertLess(out["rollback_duration_ms"], out["sla_seconds"] * 1000)
            self.assertTrue(str(out["audit_id"]), "回滚必须留下可追溯的审计号")
            self.assertEqual(str(out["previous_release_id"]), str(candidate), "previous_release_id 是被撤下的那一包")
            release_row = out["release"]
            self.assertEqual(str(release_row["release_id"]), str(stage.boot["release_binding"]["baseline_release_id"]))
            self.assertEqual(str(release_row["status"]), "stable")
            self.assertEqual(int(release_row["weight_percent"]), 100)
            self.assertEqual(out["job"]["status"], "rolled_back")
            # 同一份行构造：回滚响应里的 release 与 GET /versions 的 history 行字段一致。
            versions = self.client.get("/api/scheduler/versions", headers=self.header(RELEASE_MANAGER)).json()
            served = next(item for item in versions["history"] if item["release_id"] == str(release_row["release_id"]))
            for key in ("release_id", "ontology_version", "harness_version", "model_version", "status", "weight_percent", "revision", "domains", "can_rollback", "updated_at"):
                self.assertIn(key, release_row, release_row)
                self.assertEqual(release_row[key], served.get(key), key)
            replay = self.post(f"/api/scheduler/versions/{candidate}/rollback", RELEASE_MANAGER, body, "http-contract-rollback")
            self.assertTrue(replay.json()["replayed"])
            self.assertEqual(replay.json()["rollback_duration_ms"], out["rollback_duration_ms"], "同键重放复用首次实测，不另计一次耗时")
            self.assertEqual(replay.json()["audit_id"], out["audit_id"], "同键重放复用首条审计")
            self.assertEqual(len([row for row in stage.ledger.audits(job_id, limit=40) if str(row.get("action")) == "release:rollback"]), 1)
        finally:
            app.state.scheduler = self.stage.ledger
            app.state.releases = self.stage.release


if __name__ == "__main__":
    unittest.main()
