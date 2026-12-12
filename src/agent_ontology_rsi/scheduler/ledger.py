"""调度账本双适配器：轮次/扣费/发布推进的幂等事实只在离线身份里写，在线身份只能受控写。

沿用迭代 6 发布面（``release_center/ledger.py``）的形状——**一个基类持有写入次序，两个适配器
只提供原语**，内存供 selfcheck/单测/无库回退，PostgreSQL 供 Compose。四条不变量逐条对齐：

1. **在线只受理与审批**：``accept_trigger`` 只能追加一条 ``queued``；``approve`` 走服务端
   ``expected_revision`` 乐观锁 + 域级 Owner 判定。轮次 ``round_count``、扣费 ``tokens_spent``、
   快照/发布绑定、租约这些"会改变运行时账本"的字段只有离线适配器写（迁移 0017 的列级授权
   在库层再挡一次），在线身份既够不到列也不会调用这些方法（``_guard_offline`` 直接拒绝）。
2. **幂等键 + 唯一约束兜住重复扣费/重复发布**：``charge`` 与 ``step`` 各自带 UNIQUE(idempotency_key)，
   写侧一律 ``INSERT ... ON CONFLICT DO NOTHING`` 后复读——Worker 重启或容器故障恢复后重放同一
   候选只会 UPDATE 到同一行，**已存在的扣费不再累加轮次与 Token**，严禁重复扣费或重复发布。
3. **身份先于重放**：幂等键命中时先核对可信身份（异身份 403 且不返回任何有效结果），再比请求体
   （同身份换体 409），同身份同体才返回重放行。
4. **修订号乐观锁**：每次写都以读到的 ``revision`` 做 CAS（``UPDATE ... WHERE revision = %(expected)s``），
   并发下只有一个成功，另一个整笔事务回滚——审批行、任务行、审计行要么一起变，要么都不变。

租约回收（:meth:`PostgresSchedulerLedger.claim_next` / :meth:`abandon_stale`）与迭代 7 的
``counterfactual.run`` 心跳同款：``FOR UPDATE SKIP LOCKED`` 领取，失联超过 ``stale_seconds`` 的
running 任务回队列，重放靠上面的幂等键而不是靠"没崩过"。
"""

from __future__ import annotations

import hashlib
import json
import secrets
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Mapping, Sequence

from ..runtime import Settings
from . import contracts
from .contracts import (
    ApproveRequest,
    RollbackRequest,
    SchedulerConflict,
    SchedulerForbidden,
    SchedulerInvalid,
    SchedulerInvisible,
    TriggerRequest,
)
from .seed import SchedulerSeed

JOB_COLUMNS = (
    "job_id",
    "kind",
    "priority",
    "status",
    "trigger_reason",
    "idempotency_key",
    "round_count",
    "max_rounds",
    "tokens_spent",
    "snapshot_version",
    "release_bundle_id",
    "tenant",
    "subject",
    "revision",
    "lease_worker",
    "heartbeat_at",
)
IDEMPOTENCY_MIN = 4
SETTING_KEYS = (
    "budget",
    "checkpoint",
    "clock",
    "eval_assets",
    "age_evaluation",
    "release_binding",
    "supervisor",
    "seed_version",
)
RUN_STALE_SECONDS = 900
# 调用方自带的幂等键上界：内部键由 {job_id}:r{轮}:{角色}:a{尝试} 拼成并落在同一列 UNIQUE 里，
# 给外部键设一个可审计的长度上限，超长直接 422，而不是让请求侧塞进无界的追溯字段。
IDEMPOTENCY_MAX = 128


def now_iso(value: datetime | None = None) -> str:
    moment = value or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds")


def body_hash(payload: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(dict(payload), sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()[:16]


def replay_guard(idempotency_key: str | None) -> str:
    if not idempotency_key or not idempotency_key.strip():
        raise SchedulerInvalid("POST 面必须携带 Idempotency-Key 头")
    key = idempotency_key.strip()
    if len(key) < IDEMPOTENCY_MIN:
        raise SchedulerInvalid(f"Idempotency-Key 至少 {IDEMPOTENCY_MIN} 个字符")
    if len(key) > IDEMPOTENCY_MAX:
        raise SchedulerInvalid(f"Idempotency-Key 不得超过 {IDEMPOTENCY_MAX} 个字符")
    return key


def worker_plane_identity(actor: Mapping[str, Any]) -> tuple[str, str]:
    """幂等重放要比的"身份"，在离线写入面上是 Worker 本身，不是进程标签。

    常驻 Worker 换 ``--worker`` 标签重启、运维改跑一次性 ``scheduler-tick``、同一批 Due 触发被两枚
    进程先后看到——它们都是同一个离线写身份（``demo_evolution``），必须能重放自己的幂等键；否则崩溃恢复
    会把队列锁死在"键已存在但无人认领"。人在 HTTP 面上的 subject 仍严格隔离（跨身份复用键照旧 403）。
    """
    subject = str(actor.get("subject") or "")
    role = str(actor.get("role") or "")
    if role == contracts.SCHEDULER_WORKER_ROLE or subject.startswith(("worker:", "cli:")):
        return (contracts.SCHEDULER_WORKER_ROLE, contracts.SCHEDULER_WORKER_ROLE)
    return (subject, role)


def new_job_id(kind: str, moment: datetime) -> str:
    abbr = {"regular_batch": "reg", "high_priority_event": "evt", "cross_domain_roi_demo": "roi"}.get(kind, "job")
    return f"sjob-{abbr}-{moment.astimezone(timezone.utc).strftime('%Y%m%d%H%M%S')}-{secrets.token_hex(3)}"


def step_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """步骤行的唯一读形：``document`` 里的产物与时间戳摊平到顶层。

    PostgreSQL 与内存两套适配器都过这一个函数，Worker 的恢复点（``stored["output"]``）与契约摘要
    因此只认一种形状——否则同一行节点在两个后端读出来字段位置不同，摘要会静默变空。
    """
    base = {key: value for key, value in dict(row or {}).items() if key != "document"}
    return {**base, **dict((row or {}).get("document") or {})}


def steps_for_role(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """按七角色顺序聚合步骤行（每个角色给出最新一次尝试 + 尝试次数），供详情投影直接消费。"""
    latest: dict[str, dict[str, Any]] = {}
    counts: dict[str, int] = {}
    for row in rows:
        role = str(row.get("role") or "")
        counts[role] = counts.get(role, 0) + 1
        current = latest.get(role)
        if current is None or int(row.get("attempt") or 0) >= int(current.get("attempt") or 0):
            latest[role] = step_row(row)
    ordered: list[dict[str, Any]] = []
    for role in contracts.SUPERVISOR_ROLES:
        row = latest.get(role)
        if row is None:
            ordered.append({"role": role, "status": "pending", "attempt": 0, "attempts": 0, "output": {}})
            continue
        row["attempts"] = counts.get(role, 1)
        ordered.append(row)
    for role in sorted(set(latest) - set(contracts.SUPERVISOR_ROLES)):
        ordered.append(latest[role])
    return ordered


# ---------------------------------------------------------------------------
# 基类：写入次序与判定只写一遍
# ---------------------------------------------------------------------------
@dataclass
class _LedgerBase:
    seed: SchedulerSeed
    writer: bool = False

    # ---- 适配器原语 ----
    def _read_job(self, job_id: str) -> dict[str, Any] | None:
        raise NotImplementedError

    def _read_job_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        raise NotImplementedError

    def _read_jobs(self, *, status: Sequence[str] | None, kind: str | None, limit: int) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _read_steps(self, job_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _read_approvals(self, job_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _read_audits(self, job_id: str | None, limit: int) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _read_charges(self, job_id: str) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _read_settings(self) -> dict[str, Any]:
        raise NotImplementedError

    def _write_settings(self, key: str, value: Any, *, moment: str) -> None:
        raise NotImplementedError

    def _commit_trigger(self, row: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        raise NotImplementedError

    def _commit_approval(
        self, approval: dict[str, Any], job: dict[str, Any], expected_revision: int, audit: dict[str, Any]
    ) -> dict[str, Any]:
        raise NotImplementedError

    def _commit_job(
        self, job: dict[str, Any], expected_revision: int, *, audits: Sequence[dict[str, Any]] = ()
    ) -> dict[str, Any]:
        raise NotImplementedError

    def _commit_charge(self, charge: dict[str, Any], job: dict[str, Any], expected_revision: int) -> tuple[dict[str, Any], bool]:
        raise NotImplementedError

    def _commit_step(self, step: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        raise NotImplementedError

    def _claim(self, worker: str, moment: str, *, skip_regular: bool) -> dict[str, Any] | None:
        raise NotImplementedError

    def _abandon_stale(self, seconds: float, moment: str) -> list[str]:
        raise NotImplementedError

    # ---- 身份边界 ----
    def tick_lock(self):
        self._guard_offline("调度执行")
        return nullcontext()

    def _guard_offline(self, action: str) -> None:
        if not self.writer:
            raise SchedulerForbidden(f"{action} 只在常驻 Worker / 离线身份（demo_evolution）中执行")

    # ---- 读面 ----
    def settings_map(self) -> dict[str, Any]:
        return dict(self._read_settings())

    def setting(self, key: str, default: Any = None) -> Any:
        return self._read_settings().get(key, default)

    def jobs(self, *, status: Sequence[str] | None = None, kind: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._read_jobs(status=status, kind=kind, limit=max(1, int(limit)))
        return [contracts.job_summary(row) for row in rows]

    def role_inputs(self) -> dict[str, str]:
        """七角色入参口径（来自版本化种子）：节点详情里的 ``input_summary`` 唯一来源。"""
        return contracts.role_input_summaries(self.seed.role_contracts)

    def job_row(self, job_id: str) -> dict[str, Any] | None:
        """账本原始行 + 节点 + 签批（Worker 的内部读法）。

        这是任务状态的**唯一**内部视图：契约投影 :func:`contracts.job_detail` 从它派生，
        Worker 需要看的租约、灰度计划态原值也都在这份里——两处读同一行，不存在第二套状态。
        """
        row = self._read_job(job_id)
        if row is None:
            return None
        row["steps"] = steps_for_role(self._read_steps(job_id))
        row["approvals"] = self._read_approvals(job_id)
        return row

    def job(self, job_id: str, *, observed_at: str | None = None) -> dict[str, Any] | None:
        """任务详情的共享契约视图：HTTP／CLI／核验都读这一份。"""
        row = self.job_row(job_id)
        if row is None:
            return None
        return contracts.job_detail(row, role_inputs=self.role_inputs(), observed_at=observed_at)

    def audits(self, job_id: str | None = None, *, limit: int = 40) -> list[dict[str, Any]]:
        return self._read_audits(job_id, max(1, int(limit)))

    def find_step(self, job_id: str, role: str, attempt: int) -> dict[str, Any] | None:
        """Worker 恢复点：某角色第 N 次尝试是否已落库——已 done 就复用产物，绝不重跑副作用。"""
        for row in self._read_steps(job_id):
            if str(row.get("role")) == str(role) and int(row.get("attempt") or 0) == int(attempt):
                return row
        return None

    def step_by_key(self, job_id: str, idempotency_key: str) -> dict[str, Any] | None:
        """按幂等键取节点行：Worker 重启后凭键判断"这一轮这个节点是不是已经跑过"。"""
        for row in self._read_steps(job_id):
            if str(row.get("idempotency_key")) == str(idempotency_key):
                return row
        return None

    def charges(self, job_id: str) -> list[dict[str, Any]]:
        return self._read_charges(job_id)

    def budget(self) -> dict[str, Any]:
        stored = dict(self.setting("budget") or {})
        spent = int(stored.get("tokens_spent") or 0)
        limit = int(stored.get("monthly_token_limit") or contracts.MONTHLY_TOKEN_LIMIT)
        state = contracts.budget_state(spent, limit)
        state["cycle"] = str(stored.get("cycle") or "")
        return state

    def checkpoint(self) -> dict[str, Any]:
        return dict(self.setting("checkpoint") or {})

    # ---- 在线受控写：受理 ----
    def accept_trigger(
        self,
        request: TriggerRequest,
        *,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
        moment: datetime,
    ) -> tuple[dict[str, Any], bool]:
        """在线受控受理入口：只认人工授权身份，其余与 Worker 自动触发走同一套落库判定。"""
        if not any(role in contracts.TRIGGER_ROLES for role in roles):
            raise SchedulerForbidden("触发调度需要口径权威 / 发布经理 / 治理签批身份")
        return self._enqueue_trigger(request, actor=actor, idempotency_key=idempotency_key, moment=moment)

    def enqueue_triggered(
        self,
        request: TriggerRequest,
        *,
        actor: dict[str, Any],
        idempotency_key: str,
        moment: datetime,
    ) -> tuple[dict[str, Any], bool]:
        """离线 Worker 的混合触发发射口（§5.6）：只认写身份，键由判定输入决定，重跑不重复开批。"""
        self._guard_offline("Worker 自动触发")
        return self._enqueue_trigger(request, actor=actor, idempotency_key=idempotency_key, moment=moment)

    def _enqueue_trigger(
        self,
        request: TriggerRequest,
        *,
        actor: dict[str, Any],
        idempotency_key: str,
        moment: datetime,
    ) -> tuple[dict[str, Any], bool]:
        """把任务投进队列：字段全由服务端生成，调用方只能声明"发生了什么事件"。

        返回 ``(任务行, 是否幂等重放)``——第二个字段是 **replayed**（同键复用已有任务）而不是 created，
        在线受理口与核验都按这个口径把它当"是否重复开批"的证据。
        """
        contracts.validate_trigger(request)
        payload = request.model_dump()
        stamp = now_iso(moment)
        decision = self._trigger_decision(request, moment=moment)
        row = {
            "id": new_job_id(request.kind, moment),
            "kind": request.kind,
            "priority": decision["priority"],
            "status": "queued",
            "trigger_reason": decision["reason"],
            "idempotency_key": idempotency_key,
            "round_count": 0,
            "max_rounds": contracts.MAX_ROUNDS,
            "tokens_spent": 0,
            "snapshot_version": "",
            "release_bundle_id": "",
            "tenant": str(actor.get("tenant") or ""),
            "subject": str(actor.get("subject") or ""),
            "revision": 0,
            "created_at": stamp,
            "updated_at": stamp,
            "lease_worker": "",
            "heartbeat_at": None,
            "event_type": request.event_type,
            "domain": request.domain,
            "reported_accuracy_drop_pp": request.accuracy_drop_pp,
            "trigger_decision": decision,
            "steps": [],
            "approvals": [],
            "canary": None,
            "l4_dag": None,
            "cross_domain_alignment": None,
            "failures": [],
            "notes": list(decision.get("notes") or []),
            "idempotency": {"body_hash": body_hash(payload), "actor": actor},
        }
        if decision["priority"] == "high":
            row["notes"].append("高优事件队列：预算熔断暂停常规批次时仍继续（§5.6 保留项）")
        if row["kind"] == "cross_domain_roi_demo":
            row["notes"].append(
                "跨域 ROI 演示需经营360 + 员工360 双 Owner 分别签批后方可放量（§6.1）"
            )
        early = self._read_job_by_key(idempotency_key)
        if early is not None:
            self._guard_reuse(early, payload=payload, actor=actor)
            return early, True
        stored, created = self._commit_trigger(row)
        if not created:
            self._guard_reuse(stored, payload=payload, actor=actor)
            return stored, True
        self._commit_audit(
            {
                "audit_id": f"saud-{stored['id']}-accept",
                "job_id": str(stored["id"]),
                "release_id": "",
                "action": "scheduler:accept",
                "actor": actor,
                "document": {**payload, "priority": stored.get("priority"), "at": stamp},
                "created_at": stamp,
            }
        )
        return stored, False

    def _trigger_decision(self, request: TriggerRequest, *, moment: datetime) -> dict[str, Any]:
        """触发判定：读服务端账本与锁定阈值，请求体里的数字只作为事件载荷。"""
        checkpoint = self.checkpoint()
        budget = self.budget()
        if request.kind == "regular_batch":
            due = contracts.regular_batch_due(
                valid_trajectories=int(checkpoint.get("total_valid_trajectories") or 0),
                days_since_checkpoint=_days_between(checkpoint.get("last_checkpoint_at"), moment),
            )
            if budget["paused_regular"]:
                raise SchedulerConflict(
                    f"月度离线 Token 预算已达 {budget['ratio'] * 100:.1f}%（≥100%），常规批次已熔断暂停；"
                    "仅紧急安全 / Schema 兼容性校验可继续"
                )
            return {
                "accepted": bool(due["due"]),
                "priority": "regular",
                "rule": "regular_batch",
                "reason": f"常规批次触发：{due['reason']}",
                "checks": due,
                "notes": ([] if due["due"] else ["未达常规批次阈值，作为人工发起的批次登记"]),
            }
        if request.kind == "high_priority_event":
            measured = self._measured_drop(request.domain)
            drop = measured if measured is not None else 0.0
            verdict = contracts.high_priority_due(event_type=request.event_type, accuracy_drop_pp=drop)
            notes: list[str] = []
            if request.event_type == "accuracy_drop" and measured is not None and request.accuracy_drop_pp is not None:
                if abs(float(measured) - float(request.accuracy_drop_pp)) > 0.05:
                    notes.append(
                        f"事件载荷声明下滑 {request.accuracy_drop_pp} pp，服务端权威序列实测 {measured} pp（已留痕，判定取实测值）"
                    )
            return {
                "accepted": True,
                "priority": "high" if verdict["due"] else "regular",
                "rule": verdict["rule"],
                "reason": f"事件触发 {request.event_type}（{contracts.DOMAIN_LABELS.get(str(request.domain), request.domain or '全域')}）：{verdict['reason']}",
                "checks": verdict,
                "measured_drop_pp": measured,
                "notes": notes,
            }
        return {
            "accepted": True,
            "priority": "high",
            "rule": "cross_domain_roi_demo",
            "reason": "跨域 ROI 演示（经营＋员工区域投入产出）走事件级高优通道，便于 24 小时灰度演练",
            "checks": {"domains": contracts.cross_domain_approval_required(request.kind)},
            "notes": [],
        }

    def _measured_drop(self, domain: str | None) -> float | None:
        if not domain:
            return None
        for row in self.seed.domain_daily:
            if str(row.get("domain")) == str(domain):
                return float(row.get("drop_pp") or 0.0)
        return None

    def _guard_reuse(self, stored: Mapping[str, Any], *, payload: Mapping[str, Any], actor: Mapping[str, Any]) -> None:
        """重放必须先验身份再比体：异身份 403（不泄漏有效结果），同身份换体 409。

        离线写入面按"同一个 Worker 身份"判定（见 :func:`worker_plane_identity`）：换标签重启或改跑
        一次性 ``scheduler-tick`` 都要能重放自己那批自动触发键，崩溃恢复才不会把队列锁死。
        """
        stored_actor = ((stored.get("idempotency") or {}).get("actor") or {})
        if worker_plane_identity(stored_actor) != worker_plane_identity(actor):
            raise SchedulerForbidden("Idempotency-Key 属于另一次签名的操作，当前身份无权重放")
        if ((stored.get("idempotency") or {}).get("body_hash")) != body_hash(payload):
            raise SchedulerConflict("Idempotency-Key 已用于不同的请求体")

    def _commit_audit(self, audit: dict[str, Any]) -> None:  # pragma: no cover - 由适配器实现
        raise NotImplementedError

    # ---- 在线受控写：跨域双 Owner 审批 ----
    def approve(
        self,
        job_id: str,
        request: ApproveRequest,
        *,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
        moment: datetime,
    ) -> tuple[dict[str, Any], bool]:
        row = self._read_job(job_id)
        if row is None:
            raise SchedulerInvisible(f"调度任务 {job_id} 不存在或不可见")
        approvals = self._read_approvals(job_id)
        for entry in approvals:
            if entry.get("idempotency_key") != idempotency_key:
                continue
            entry_actor = dict(entry.get("actor") or {})
            if (str(entry_actor.get("subject") or ""), str(entry_actor.get("role") or "")) != (
                str(actor.get("subject") or ""),
                str(actor.get("role") or ""),
            ):
                raise SchedulerForbidden("Idempotency-Key 属于另一次签名的操作，当前身份无权重放")
            if entry.get("body_hash") != body_hash(request.model_dump()):
                raise SchedulerConflict("Idempotency-Key 已用于不同的签批体")
            return (self.job(job_id, observed_at=now_iso(moment)) or row), True
        decision = contracts.normalise_decision(request.decision)
        if request.domain not in contracts.DOMAIN_LABELS:
            raise SchedulerInvalid(f"未知业务域 {request.domain!r}")
        if not contracts.domain_approvable_for_roles(request.domain, roles):
            raise SchedulerForbidden(
                f"{contracts.DOMAIN_LABELS[request.domain]} 需要 {'/'.join(contracts.DOMAIN_APPROVAL_ROLES[request.domain])} 签批，当前身份无权"
            )
        if row.get("status") != "awaiting_approval":
            raise SchedulerConflict(f"任务当前状态 {row['status']} 不接受签批（需 awaiting_approval）")
        self._check_revision(row, request.expected_revision)
        stamp = now_iso(moment)
        existing = next((entry for entry in approvals if str(entry.get("domain")) == request.domain), None)
        if existing is not None and str(existing.get("status")) != "pending":
            raise SchedulerConflict(
                f"{contracts.DOMAIN_LABELS[request.domain]} 已由 {((existing.get('actor') or {}).get('subject') or '未知主体')} 签批为 {existing['status']}"
            )
        approval = {
            "approval_id": (existing or {}).get("approval_id") or f"sapp-{job_id}-{request.domain}",
            "job_id": job_id,
            "domain": request.domain,
            "required_role": "/".join(contracts.DOMAIN_APPROVAL_ROLES[request.domain]),
            "status": decision,
            "actor": actor,
            "reason": request.reason,
            "decided_at": stamp,
            "idempotency_key": idempotency_key,
            "body_hash": body_hash(request.model_dump()),
            "document": {"label": contracts.DOMAIN_LABELS[request.domain], "roles": list(roles)},
            "created_at": (existing or {}).get("created_at") or stamp,
        }
        gate = contracts.approval_gate(
            row, [*(approvals if existing is None else [entry for entry in approvals if entry.get("domain") != request.domain]), approval]
        )
        # 非跨域任务没有强制双 Owner 清单，但仍要**本域** Owner 签批才算放行（防止拿无关域的签批抬状态）。
        needed = gate["required_domains"] or [str(row.get("domain") or "")]
        approved_domains = {str(domain) for domain in (gate["approved_domains"] or [])}
        ready = gate["ready"] and not gate["blocked"] and set(needed) <= approved_domains
        updated = dict(row)
        updated["updated_at"] = stamp
        updated["revision"] = int(row.get("revision") or 0) + 1
        notes = list(updated.get("notes") or [])
        notes.append(
            f"{contracts.DOMAIN_LABELS[request.domain]} {'签批通过' if decision == 'approved' else '否决'}："
            f"{request.reason}（{actor.get('subject')}）"
        )
        if decision == "rejected":
            updated["status"] = "failed"
            updated["failures"] = [*(updated.get("failures") or []), {"node": "approval", "reason": f"{request.domain} 被否决", "at": stamp}]
            notes.append("审批否决：任务进入 failed，不再放量（终态可重投队列）")
        elif ready:
            updated["status"] = "canary_observing"
            canary = dict(updated.get("canary") or {})
            canary.update(
                {
                    # 在线身份只把"签批齐备、可以灰度"落账：把 10% 真写进发布账本是 Worker 的
                    # release_controller 节点。这里若直接标 observing/10%，页面会假装灰度已生效，
                    # 24 小时窗口也会从签批时刻起算，而不是从放量时刻。
                    "status": "approved",
                    "weight_percent": 0,
                    "planned_weight_percent": contracts.CANARY_WEIGHT_PERCENT,
                    "approved_at": stamp,
                    "observe_hours": contracts.CANARY_OBSERVE_HOURS,
                    "release_bundle_id": str(updated.get("release_bundle_id") or ""),
                }
            )
            updated["canary"] = canary
            notes.append(
                f"双 Owner 齐签 → 交由离线 Worker 落地 {contracts.CANARY_WEIGHT_PERCENT}% 灰度并观察 "
                f"{contracts.CANARY_OBSERVE_HOURS} 小时（模拟时钟；在线面不改发布权重）"
            )
        else:
            still = [domain for domain in needed if domain not in approved_domains and domain]
            notes.append(
                f"签批已记录，仍待: {'、'.join(contracts.DOMAIN_LABELS.get(d, d) for d in still) or '本域 Owner 之外的域'}"
            )
        updated["notes"] = notes
        audit = {
            "audit_id": f"saud-{job_id}-approve-{request.domain}",
            "job_id": job_id,
            "release_id": str(row.get("release_bundle_id") or ""),
            "action": f"approval:{decision}",
            "actor": actor,
            "document": {**request.model_dump(), "decision": decision, "job_status_after": updated["status"], "at": stamp},
            "created_at": stamp,
        }
        committed = self._commit_approval(approval, updated, int(row.get("revision") or 0), audit)
        # 提交后的行本身不含签批清单（详情读的是签批表）：这里补上本次签批，兜住"重读失败只能用返回行"的调用方。
        prior = approvals if existing is None else [entry for entry in approvals if str(entry.get("domain")) != request.domain]
        committed["approvals"] = [*prior, approval]
        return committed, False

    def _check_revision(self, row: Mapping[str, Any], expected: int) -> None:
        if int(row.get("revision") or 0) != int(expected):
            raise SchedulerConflict(
                f"修订号过期：当前 {row.get('revision')}，请求期望 {expected}，请重读任务详情后重试"
            )

    # ---- 在线受控写：回滚留痕（发布动作本身走 Version Center 同源账本）----
    def record_rollback(
        self,
        request: RollbackRequest,
        *,
        job_id: str,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
        release_id: str,
        duration_ms: int,
        moment: datetime,
        detail: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not any(role in contracts.ROLLBACK_ROLES for role in roles):
            raise SchedulerForbidden("一键回滚需要发布经理或口径权威 Owner 身份")
        for entry in self.audits(None, limit=200):
            # 重放先认身份、再复用首条留痕：第二次回滚不该再抬修订号、再追加一条"我又回滚了一次"。
            if str(entry.get("action")) != "release:rollback":
                continue
            if str((entry.get("document") or {}).get("idempotency_key") or "") != str(idempotency_key):
                continue
            entry_actor = dict(entry.get("actor") or {})
            if (str(entry_actor.get("subject") or ""), str(entry_actor.get("role") or "")) != (
                str(actor.get("subject") or ""),
                str(actor.get("role") or ""),
            ):
                raise SchedulerForbidden("Idempotency-Key 属于另一次签名的操作，当前身份无权重放")
            return entry
        row = self._read_job(job_id) if job_id else None
        stamp = now_iso(moment)
        audit = {
            "audit_id": f"saud-rollback-{release_id}-{body_hash({'k': idempotency_key})}",
            "job_id": str(job_id or (row or {}).get("id") or ""),
            "release_id": release_id,
            "action": "release:rollback",
            "actor": actor,
            "document": {
                **request.model_dump(),
                "idempotency_key": idempotency_key,
                "rollback_duration_ms": int(duration_ms),
                "at": stamp,
                "detail": dict(detail or {}),
            },
            "created_at": stamp,
        }
        self._commit_audit(audit)
        if row is None:
            return audit
        if str(row.get("release_bundle_id") or "") != release_id:
            return audit
        if not contracts.may_job_transition(str(row.get("status") or ""), "rolled_back"):
            # 从未放量到位的任务没有"回滚"可言：留审计证据，但不伪造一条状态转移。
            audit["document"]["job_status_unchanged"] = str(row.get("status") or "")
            return audit
        updated = dict(row)
        updated["status"] = "rolled_back"
        updated["revision"] = int(row.get("revision") or 0) + 1
        updated["updated_at"] = stamp
        canary = dict(updated.get("canary") or {})
        canary.update({"status": "rolled_back", "weight_percent": 0, "rolled_back_at": stamp})
        updated["canary"] = canary
        updated["notes"] = [
            *(updated.get("notes") or []),
            f"授权一键回滚至 {request.target_release_id or release_id}，实测耗时 {duration_ms} ms（在线路由即时回到旧稳定发布包，在飞会话仍绑启动时快照）",
        ]
        self._commit_job(updated, int(row.get("revision") or 0), audits=[audit])
        # 统一返回审计行（含 audit_id）：调用方要的是"这次回滚的证据编号"，重放时也必须是同一条。
        return audit

    # ---- 离线写侧：Worker / 引导链 ----
    def claim_next(self, *, worker: str, moment: datetime) -> dict[str, Any] | None:
        self._guard_offline("任务领取")
        return self._claim(worker, now_iso(moment), skip_regular=self.budget()["paused_regular"])

    def abandon_stale(self, *, seconds: float = RUN_STALE_SECONDS, moment: datetime | None = None) -> list[str]:
        self._guard_offline("失联任务回收")
        return self._abandon_stale(float(seconds), now_iso(moment or datetime.now(timezone.utc)))

    def heartbeat(self, job_id: str, *, worker: str, moment: datetime) -> dict[str, Any]:
        self._guard_offline("心跳")
        row = self._require(job_id)
        updated = dict(row)
        updated["heartbeat_at"] = now_iso(moment)
        updated["lease_worker"] = worker
        return self._commit_job(updated, int(row["revision"]))

    def transition(self, job_id: str, to: str, *, expected_revision: int | None = None, moment: datetime, **fields: Any) -> dict[str, Any]:
        """状态机推进：非法出边 409，字段更新与状态一起落（Worker 与审批面共用）。"""
        self._guard_offline("状态推进")
        row = self._require(job_id)
        current = str(row.get("status") or "")
        if not contracts.may_job_transition(current, to):
            raise SchedulerConflict(f"非法状态转移 {current} → {to}（允许: {list(contracts.JOB_TRANSITIONS.get(current, ()))}）")
        expected = int(row.get("revision") or 0) if expected_revision is None else int(expected_revision)
        self._check_revision(row, expected)
        updated = dict(row)
        updated.update(fields)
        updated["status"] = to
        updated["updated_at"] = now_iso(moment)
        updated["revision"] = expected + 1
        return self._commit_job(updated, expected)

    def save(self, job_id: str, *, expected_revision: int | None = None, moment: datetime, **fields: Any) -> dict[str, Any]:
        """Worker 的文档级写入（步骤产物、灰度观测、L4 DAG、跨域对齐等）。"""
        self._guard_offline("账本写入")
        row = self._require(job_id)
        expected = int(row.get("revision") or 0) if expected_revision is None else int(expected_revision)
        self._check_revision(row, expected)
        updated = dict(row)
        updated.update(fields)
        updated["updated_at"] = now_iso(moment)
        updated["revision"] = expected + 1
        return self._commit_job(updated, expected)

    def record_step(self, job_id: str, step: Mapping[str, Any], *, moment: datetime) -> tuple[dict[str, Any], bool]:
        """角色节点落库（UNIQUE(idempotency_key) 兜底）：重放同键返回同一行，不重复计副作用。"""
        self._guard_offline("角色步骤写入")
        role = str(step.get("role") or "")
        if role not in contracts.SUPERVISOR_ROLES:
            raise SchedulerInvalid(f"未知角色节点 {role!r}")
        attempt = int(step.get("attempt") or 0)
        key = str(step.get("idempotency_key") or contracts.role_idempotency_prefix(job_id, role, attempt))
        row = {
            # step_id 直接用幂等键：两者一一对应，重试链（a1 failed / a2 done）因此各有其行，
            # 而 UNIQUE(idempotency_key) 仍是数据库层的兜底——同键重放命中同一行，不重复计副作用。
            "step_id": key,
            "job_id": job_id,
            "role": role,
            "status": str(step.get("status") or "done"),
            "attempt": attempt,
            "idempotency_key": key,
            "document": {
                "output": dict(step.get("output") or {}),
                "error": step.get("error"),
                "started_at": step.get("started_at"),
                "finished_at": step.get("finished_at") or now_iso(moment),
                "deterministic": role in contracts.DETERMINISTIC_ROLES,
            },
            "created_at": now_iso(moment),
            "updated_at": now_iso(moment),
        }
        return self._commit_step(row)

    def charge_round(self, job_id: str, *, round_idx: int, idempotency_key: str, tokens: int, moment: datetime) -> tuple[dict[str, Any], bool]:
        """一笔扣费 = 一轮预算：唯一 charge 键 + 单事务 CAS，重放既不重复扣费也不重复抬轮次。"""
        self._guard_offline("离线扣费")
        row = self._require(job_id)
        tokens = int(tokens)
        if tokens <= 0:
            raise SchedulerInvalid("扣费 Token 必须为正数")
        expected = int(row.get("revision") or 0)
        charge = {
            "charge_id": f"schg-{job_id}-r{round_idx}",
            "job_id": job_id,
            "idempotency_key": idempotency_key,
            "round_idx": int(round_idx),
            "tokens": tokens,
            "document": {"at": now_iso(moment)},
            "created_at": now_iso(moment),
        }
        return self._commit_charge(charge, row, expected)

    def write_settings(self, values: Mapping[str, Any], *, moment: datetime) -> dict[str, Any]:
        self._guard_offline("调度配置写入")
        stamp = now_iso(moment)
        for key, value in values.items():
            if key not in SETTING_KEYS:
                raise SchedulerInvalid(f"未知调度配置项 {key!r}")
            self._write_settings(key, value, moment=stamp)
        return self.settings_map()

    def add_trajectories(self, counts: Mapping[str, int], *, moment: datetime) -> dict[str, Any]:
        """有效轨迹计数（离线写）：常规批次阈值因此读的是账本，不是请求体。"""
        self._guard_offline("有效轨迹计数")
        checkpoint = self.checkpoint()
        per_domain = dict(checkpoint.get("valid_trajectories") or {})
        for domain, count in counts.items():
            if domain not in contracts.DOMAIN_LABELS:
                raise SchedulerInvalid(f"未知业务域 {domain!r}")
            per_domain[domain] = int(per_domain.get(domain) or 0) + int(count)
        checkpoint["valid_trajectories"] = per_domain
        checkpoint["total_valid_trajectories"] = sum(int(value) for value in per_domain.values())
        checkpoint["updated_at"] = now_iso(moment)
        self._write_settings("checkpoint", checkpoint, moment=now_iso(moment))
        return checkpoint

    def reset_checkpoint(self, *, moment: datetime, keep_trajectories: bool = False) -> dict[str, Any]:
        self._guard_offline("Checkpoint 推进")
        stamp = now_iso(moment)
        checkpoint = self.checkpoint()
        checkpoint["last_checkpoint_at"] = stamp
        if not keep_trajectories:
            checkpoint["valid_trajectories"] = dict.fromkeys(contracts.BUSINESS_DOMAINS, 0)
            checkpoint["total_valid_trajectories"] = 0
        self._write_settings("checkpoint", checkpoint, moment=stamp)
        return checkpoint

    def _require(self, job_id: str) -> dict[str, Any]:
        row = self._read_job(job_id)
        if row is None:
            raise SchedulerInvisible(f"调度任务 {job_id} 不存在或不可见")
        return row


# ---------------------------------------------------------------------------
# 内存适配器（selfcheck / 单测 / 无库回退）
# ---------------------------------------------------------------------------
@dataclass
class InMemorySchedulerLedger(_LedgerBase):
    jobs_rows: list[dict[str, Any]] = field(default_factory=list)
    steps: dict[str, dict[str, Any]] = field(default_factory=dict)
    charge_rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    approvals: dict[str, dict[str, Any]] = field(default_factory=dict)
    audit_rows: list[dict[str, Any]] = field(default_factory=list)
    settings: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_seed(cls, seed: SchedulerSeed, *, writer: bool = False) -> "InMemorySchedulerLedger":
        ledger = cls(seed=seed, writer=writer)
        ledger.settings = _default_settings(seed)
        return ledger

    # ---- 原语 ----
    def _read_job(self, job_id: str) -> dict[str, Any] | None:
        row = next((item for item in self.jobs_rows if str(item.get("id")) == str(job_id)), None)
        return dict(row) if row else None

    def _read_job_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        row = next((item for item in self.jobs_rows if str(item.get("idempotency_key")) == str(idempotency_key)), None)
        return dict(row) if row else None

    def _read_jobs(self, *, status: Sequence[str] | None, kind: str | None, limit: int) -> list[dict[str, Any]]:
        rows = [dict(row) for row in self.jobs_rows]
        if status:
            wanted = set(status)
            rows = [row for row in rows if str(row.get("status")) in wanted]
        if kind:
            rows = [row for row in rows if str(row.get("kind")) == str(kind)]
        rows.sort(key=lambda row: (str(row.get("created_at") or ""), str(row.get("id"))), reverse=True)
        return rows[:limit]

    def _read_steps(self, job_id: str) -> list[dict[str, Any]]:
        order = {role: index for index, role in enumerate(contracts.SUPERVISOR_ROLES)}
        rows = [dict(row) for row in self.steps.values() if str(row.get("job_id")) == str(job_id)]
        rows.sort(key=lambda row: (order.get(str(row.get("role")), 99), int(row.get("attempt") or 0)))
        return [step_row(row) for row in rows]

    def _read_approvals(self, job_id: str) -> list[dict[str, Any]]:
        return [
            dict(row)
            for row in self.approvals.values()
            if str(row.get("job_id")) == str(job_id)
        ]

    def _read_audits(self, job_id: str | None, limit: int) -> list[dict[str, Any]]:
        rows = [dict(row) for row in self.audit_rows if job_id is None or str(row.get("job_id")) == str(job_id)]
        return rows[-limit:][::-1]

    def _read_settings(self) -> dict[str, Any]:
        return json.loads(json.dumps(self.settings, ensure_ascii=False))

    def _read_charges(self, job_id: str) -> list[dict[str, Any]]:
        return [dict(row) for row in self.charge_rows.values() if str(row.get("job_id")) == str(job_id)]

    def _write_settings(self, key: str, value: Any, *, moment: str) -> None:
        self.settings[key] = value

    def _commit_trigger(self, row: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        existing = self._read_job_by_key(str(row["idempotency_key"]))
        if existing is not None:
            return existing, False
        self.jobs_rows.append(dict(row))
        return dict(row), True

    def _commit_audit(self, audit: dict[str, Any]) -> None:
        if any(str(row.get("audit_id")) == str(audit["audit_id"]) for row in self.audit_rows):
            return
        self.audit_rows.append(dict(audit))

    def _commit_approval(
        self, approval: dict[str, Any], job: dict[str, Any], expected_revision: int, audit: dict[str, Any]
    ) -> dict[str, Any]:
        current = self._read_job(str(job["id"])) or {}
        if int(current.get("revision") or 0) != int(expected_revision):
            raise SchedulerConflict("并发写入抢先：任务修订号已变化")
        self.approvals[str(approval["approval_id"])] = dict(approval)
        self._replace_job(job)
        self._commit_audit(audit)
        return dict(job)

    def _commit_job(
        self, job: dict[str, Any], expected_revision: int, *, audits: Sequence[dict[str, Any]] = ()
    ) -> dict[str, Any]:
        current = self._read_job(str(job["id"])) or {}
        if int(current.get("revision") or 0) != int(expected_revision):
            raise SchedulerConflict("并发写入抢先：任务修订号已变化")
        self._replace_job(job)
        for audit in audits:
            self._commit_audit(audit)
        return dict(job)

    def _replace_job(self, job: dict[str, Any]) -> None:
        for index, row in enumerate(self.jobs_rows):
            if str(row.get("id")) == str(job.get("id")):
                self.jobs_rows[index] = dict(job)
                return
        self.jobs_rows.append(dict(job))

    def _commit_step(self, step: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        existing = self.steps.get(str(step["step_id"]))
        if existing is not None or str(step["idempotency_key"]) in {
            str(row["idempotency_key"]) for row in self.steps.values()
        }:
            return dict(existing or step), False
        self.steps[str(step["step_id"])] = dict(step)
        return dict(step), True

    def _commit_charge(self, charge: dict[str, Any], job: dict[str, Any], expected_revision: int) -> tuple[dict[str, Any], bool]:
        if str(charge["idempotency_key"]) in {str(row["idempotency_key"]) for row in self.charge_rows.values()}:
            return dict(self.charge_rows.get(str(charge["charge_id"])) or charge), False
        current = self._read_job(str(job["id"])) or {}
        if int(current.get("revision") or 0) != int(expected_revision):
            raise SchedulerConflict("并发写入抢先：任务修订号已变化")
        self.charge_rows[str(charge["charge_id"])] = dict(charge)
        updated = dict(current)
        updated["tokens_spent"] = int(current.get("tokens_spent") or 0) + int(charge["tokens"])
        updated["round_count"] = max(int(current.get("round_count") or 0), int(charge["round_idx"]) + 1)
        updated["revision"] = expected_revision + 1
        updated["updated_at"] = str(charge["created_at"])
        self._replace_job(updated)
        budget = dict(self.settings.get("budget") or {})
        budget["tokens_spent"] = int(budget.get("tokens_spent") or 0) + int(charge["tokens"])
        self.settings["budget"] = budget
        return dict(charge), True

    def _claim(self, worker: str, moment: str, *, skip_regular: bool) -> dict[str, Any] | None:
        for row in sorted(self.jobs_rows, key=lambda item: (str(item.get("created_at") or ""), str(item.get("id")))):
            if str(row.get("status")) != "queued":
                continue
            if skip_regular and str(row.get("priority")) == "regular":
                continue
            row["status"] = "running"
            row["lease_worker"] = worker
            row["heartbeat_at"] = moment
            row["updated_at"] = moment
            row["revision"] = int(row.get("revision") or 0) + 1
            return dict(row)
        return None

    def _abandon_stale(self, seconds: float, moment: str) -> list[str]:
        reclaimed: list[str] = []
        for row in self.jobs_rows:
            if str(row.get("status")) != "running":
                continue
            last = str(row.get("heartbeat_at") or row.get("updated_at") or "")
            if _seconds_between(last, moment) > seconds:
                row["status"] = "queued"
                row["lease_worker"] = ""
                row["heartbeat_at"] = None
                row["updated_at"] = moment
                row["revision"] = int(row.get("revision") or 0) + 1
                row["notes"] = [*(row.get("notes") or []), f"Worker 失联超过 {int(seconds)}s，任务已回收重排（幂等键保证不重复扣费）"]
                reclaimed.append(str(row["id"]))
        return reclaimed


# ---------------------------------------------------------------------------
# PostgreSQL 适配器（Compose 常驻 Worker / 在线受控写）
# ---------------------------------------------------------------------------
@dataclass
class PostgresSchedulerLedger(_LedgerBase):
    dsn: str = ""
    # 在线身份只拿到列级授权（status/revision/updated_at/document），够不到轮次与扣费列。
    offline: bool = False

    @classmethod
    def connect(cls, dsn: str, seed: SchedulerSeed, *, writer: bool) -> "PostgresSchedulerLedger":
        return cls(dsn=dsn, seed=seed, writer=writer, offline=writer)

    def _connect(self) -> Any:
        import psycopg
        from psycopg.rows import dict_row

        return psycopg.connect(self.dsn, connect_timeout=5, row_factory=dict_row)

    @contextmanager
    def tick_lock(self) -> Iterator[None]:
        """Serialize CLI, verification probes and Temporal retries, including after timeouts."""
        self._guard_offline("调度执行")
        with self._connect() as connection:
            connection.execute("SET LOCAL lock_timeout = '20s'")
            connection.execute("SELECT pg_advisory_xact_lock(hashtext('scheduler.tick'))")
            yield

    def _job_row(self, row: Mapping[str, Any]) -> dict[str, Any]:
        document = dict(row.get("document") or {})
        # 列值权威：轮次与扣费来自列，document 被改写也抬不动账本（迁移 0017 的列级授权）。
        document.update(
            {
                "id": str(row["job_id"]),
                "kind": str(row["kind"]),
                "priority": str(row["priority"]),
                "status": str(row["status"]),
                "trigger_reason": str(row["trigger_reason"] or ""),
                "idempotency_key": str(row["idempotency_key"]),
                "round_count": int(row["round_count"] or 0),
                "max_rounds": int(row["max_rounds"] or contracts.MAX_ROUNDS),
                "tokens_spent": int(row["tokens_spent"] or 0),
                "snapshot_version": str(row["snapshot_version"] or ""),
                "release_bundle_id": str(row["release_bundle_id"] or ""),
                "tenant": str(row["tenant"] or ""),
                "subject": str(row["subject"] or ""),
                "revision": int(row["revision"] or 0),
                "created_at": _ts(row.get("created_at")),
                "updated_at": _ts(row.get("updated_at")),
                "lease_worker": str(row["lease_worker"] or ""),
                "heartbeat_at": _ts(row.get("heartbeat_at")),
            }
        )
        return document

    def _read_job(self, job_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM scheduler.job WHERE job_id = %(id)s", {"id": str(job_id)}).fetchone()
        return self._job_row(row) if row else None

    def _read_job_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM scheduler.job WHERE idempotency_key = %(key)s", {"key": str(idempotency_key)}
            ).fetchone()
        return self._job_row(row) if row else None

    def _read_jobs(self, *, status: Sequence[str] | None, kind: str | None, limit: int) -> list[dict[str, Any]]:
        sql = ["SELECT * FROM scheduler.job WHERE 1 = 1"]
        params: dict[str, Any] = {"limit": int(limit)}
        if status:
            sql.append("AND status = ANY(%(status)s)")
            params["status"] = list(status)
        if kind:
            sql.append("AND kind = %(kind)s")
            params["kind"] = str(kind)
        sql.append("ORDER BY created_at DESC, job_id LIMIT %(limit)s")
        with self._connect() as connection:
            rows = connection.execute(" ".join(sql), params).fetchall()
        return [self._job_row(row) for row in rows]

    def _read_steps(self, job_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM scheduler.step WHERE job_id = %(id)s", {"id": str(job_id)}
            ).fetchall()
        return [
            step_row(
                {
                    "step_id": str(row["step_id"]),
                    "job_id": str(row["job_id"]),
                    "role": str(row["role"]),
                    "status": str(row["status"]),
                    "attempt": int(row["attempt"] or 0),
                    "idempotency_key": str(row["idempotency_key"]),
                    "created_at": _ts(row.get("created_at")),
                    "updated_at": _ts(row.get("updated_at")),
                    "document": dict(row.get("document") or {}),
                }
            )
            for row in rows
        ]

    def _read_charges(self, job_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM scheduler.charge WHERE job_id = %(id)s ORDER BY round_idx", {"id": str(job_id)}
            ).fetchall()
        return [
            {
                "charge_id": str(row["charge_id"]),
                "job_id": str(row["job_id"]),
                "idempotency_key": str(row["idempotency_key"]),
                "round_idx": int(row["round_idx"] or 0),
                "tokens": int(row["tokens"] or 0),
                "created_at": _ts(row.get("created_at")),
            }
            for row in rows
        ]

    def _read_approvals(self, job_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM scheduler.approval WHERE job_id = %(id)s ORDER BY created_at", {"id": str(job_id)}
            ).fetchall()
        return [
            {
                "approval_id": str(row["approval_id"]),
                "domain": str(row["domain"]),
                "required_role": str(row["required_role"]),
                "status": str(row["status"]),
                "actor": dict(row.get("actor") or {}),
                "reason": str(row["reason"] or ""),
                "decided_at": _ts(row.get("decided_at")),
                "idempotency_key": str(row["idempotency_key"]),
                "created_at": _ts(row.get("created_at")),
                **dict(row.get("document") or {}),
            }
            for row in rows
        ]

    def _read_audits(self, job_id: str | None, limit: int) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": int(limit)}
        clause = ""
        if job_id:
            clause = "WHERE job_id = %(id)s"
            params["id"] = str(job_id)
        with self._connect() as connection:
            rows = connection.execute(
                f"SELECT audit_id, job_id, release_id, action, actor, document, created_at FROM scheduler.audit "
                f"{clause} ORDER BY created_at DESC LIMIT %(limit)s",
                params,
            ).fetchall()
        return [
            {
                "audit_id": str(row["audit_id"]),
                "job_id": str(row["job_id"] or ""),
                "release_id": str(row["release_id"] or ""),
                "action": str(row["action"]),
                "actor": dict(row.get("actor") or {}),
                "document": dict(row.get("document") or {}),
                "created_at": _ts(row.get("created_at")),
            }
            for row in rows
        ]

    def _read_settings(self) -> dict[str, Any]:
        with self._connect() as connection:
            rows = connection.execute("SELECT key, value FROM scheduler.setting").fetchall()
        return {str(row["key"]): row["value"] for row in rows}

    def _write_settings(self, key: str, value: Any, *, moment: str) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO scheduler.setting (key, value, updated_at)
                VALUES (%(key)s, %(value)s, %(at)s::timestamptz)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
                """,
                {"key": key, "value": json.dumps(value, ensure_ascii=False), "at": moment},
            )

    def _job_sql(self, row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "id": str(row["id"]),
            "kind": str(row["kind"]),
            "priority": str(row.get("priority") or "regular"),
            "status": str(row.get("status") or "queued"),
            "trigger_reason": str(row.get("trigger_reason") or ""),
            "key": str(row["idempotency_key"]),
            "round_count": int(row.get("round_count") or 0),
            "max_rounds": int(row.get("max_rounds") or contracts.MAX_ROUNDS),
            "tokens_spent": int(row.get("tokens_spent") or 0),
            "snapshot_version": str(row.get("snapshot_version") or ""),
            "release_bundle_id": str(row.get("release_bundle_id") or ""),
            "tenant": str(row.get("tenant") or ""),
            "subject": str(row.get("subject") or ""),
            "revision": int(row.get("revision") or 0),
            "document": json.dumps(_document_of(row), ensure_ascii=False),
            "worker": str(row.get("lease_worker") or ""),
            "heartbeat": row.get("heartbeat_at"),
        }

    def _commit_trigger(self, row: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        params = self._job_sql(row)
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO scheduler.job (job_id, kind, priority, status, trigger_reason, idempotency_key,
                                           round_count, max_rounds, tokens_spent, snapshot_version,
                                           release_bundle_id, tenant, subject, revision, document,
                                           lease_worker, created_at, updated_at)
                VALUES (%(id)s, %(kind)s, %(priority)s, %(status)s, %(trigger_reason)s, %(key)s,
                        %(round_count)s, %(max_rounds)s, %(tokens_spent)s, %(snapshot_version)s,
                        %(release_bundle_id)s, %(tenant)s, %(subject)s, %(revision)s, %(document)s,
                        %(worker)s, %(created_at)s::timestamptz, %(updated_at)s::timestamptz)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                {**params, "created_at": row.get("created_at"), "updated_at": row.get("updated_at")},
            )
            stored = connection.execute(
                "SELECT * FROM scheduler.job WHERE idempotency_key = %(key)s", {"key": params["key"]}
            ).fetchone()
        document = self._job_row(stored)
        return document, str(document["id"]) == str(row["id"])

    def _commit_audit(self, audit: dict[str, Any]) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO scheduler.audit (audit_id, job_id, release_id, action, actor, document, created_at)
                VALUES (%(id)s, %(job)s, %(release)s, %(action)s, %(actor)s, %(document)s, %(at)s::timestamptz)
                ON CONFLICT (audit_id) DO NOTHING
                """,
                {
                    "id": str(audit["audit_id"]),
                    "job": str(audit.get("job_id") or ""),
                    "release": str(audit.get("release_id") or ""),
                    "action": str(audit["action"]),
                    "actor": json.dumps(audit.get("actor") or {}, ensure_ascii=False),
                    "document": json.dumps(audit.get("document") or {}, ensure_ascii=False),
                    "at": audit.get("created_at"),
                },
            )

    def _update_job(self, connection: Any, job: Mapping[str, Any], expected_revision: int) -> None:
        # 在线身份只有 (status, revision, updated_at, document) 的列级授权（见迁移 0017）：
        # 触发原因、轮次、扣费、租约与心跳一律只在离线写侧带上——多写一列就是 500 而不是 403。
        sets = [
            "status = %(status)s",
            "revision = %(revision)s",
            "document = %(document)s",
            "updated_at = %(updated_at)s::timestamptz",
        ]
        if self.offline:
            sets.extend(
                [
                    "trigger_reason = %(trigger_reason)s",
                    "round_count = %(round_count)s",
                    "tokens_spent = %(tokens_spent)s",
                    "snapshot_version = %(snapshot_version)s",
                    "release_bundle_id = %(release_bundle_id)s",
                    "lease_worker = %(worker)s",
                    "heartbeat_at = %(heartbeat)s::timestamptz",
                ]
            )
        params = self._job_sql(job)
        params["heartbeat"] = job.get("heartbeat_at")
        hit = connection.execute(
            "UPDATE scheduler.job SET " + ", ".join(sets) + " WHERE job_id = %(id)s AND revision = %(expected)s",
            {**params, "expected": int(expected_revision), "updated_at": job.get("updated_at")},
        )
        if int(getattr(hit, "rowcount", 0) or 0) != 1:
            raise SchedulerConflict("并发写入抢先：任务修订号已变化，请重读详情后重试")

    def _commit_approval(
        self, approval: dict[str, Any], job: dict[str, Any], expected_revision: int, audit: dict[str, Any]
    ) -> dict[str, Any]:
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO scheduler.approval (approval_id, job_id, domain, required_role, status, actor,
                                                reason, decided_at, idempotency_key, document, created_at)
                VALUES (%(id)s, %(job)s, %(domain)s, %(role)s, %(status)s, %(actor)s, %(reason)s,
                        %(decided)s::timestamptz, %(key)s, %(document)s, %(created)s::timestamptz)
                ON CONFLICT (job_id, domain) DO NOTHING
                """,
                {
                    "id": str(approval["approval_id"]),
                    "job": str(approval["job_id"]),
                    "domain": str(approval["domain"]),
                    "role": str(approval["required_role"]),
                    "status": str(approval["status"]),
                    "actor": json.dumps(approval.get("actor") or {}, ensure_ascii=False),
                    "reason": str(approval.get("reason") or ""),
                    "decided": approval.get("decided_at"),
                    "key": str(approval["idempotency_key"]),
                    "document": json.dumps(
                        {**dict(approval.get("document") or {}), "body_hash": approval.get("body_hash")},
                        ensure_ascii=False,
                    ),
                    "created": approval.get("created_at"),
                },
            )
            self._update_job(connection, job, expected_revision)
            connection.execute(
                """
                INSERT INTO scheduler.audit (audit_id, job_id, release_id, action, actor, document, created_at)
                VALUES (%(id)s, %(job)s, %(release)s, %(action)s, %(actor)s, %(document)s, %(at)s::timestamptz)
                ON CONFLICT (audit_id) DO NOTHING
                """,
                {
                    "id": str(audit["audit_id"]),
                    "job": str(audit.get("job_id") or ""),
                    "release": str(audit.get("release_id") or ""),
                    "action": str(audit["action"]),
                    "actor": json.dumps(audit.get("actor") or {}, ensure_ascii=False),
                    "document": json.dumps(audit.get("document") or {}, ensure_ascii=False),
                    "at": audit.get("created_at"),
                },
            )
        return dict(job)

    def _commit_job(
        self, job: dict[str, Any], expected_revision: int, *, audits: Sequence[dict[str, Any]] = ()
    ) -> dict[str, Any]:
        with self._connect() as connection:
            self._update_job(connection, job, expected_revision)
            for audit in audits:
                connection.execute(
                    """
                    INSERT INTO scheduler.audit (audit_id, job_id, release_id, action, actor, document, created_at)
                    VALUES (%(id)s, %(job)s, %(release)s, %(action)s, %(actor)s, %(document)s, %(at)s::timestamptz)
                    ON CONFLICT (audit_id) DO NOTHING
                    """,
                    {
                        "id": str(audit["audit_id"]),
                        "job": str(audit.get("job_id") or ""),
                        "release": str(audit.get("release_id") or ""),
                        "action": str(audit["action"]),
                        "actor": json.dumps(audit.get("actor") or {}, ensure_ascii=False),
                        "document": json.dumps(audit.get("document") or {}, ensure_ascii=False),
                        "at": audit.get("created_at"),
                    },
                )
        return dict(job)

    def _commit_step(self, step: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        with self._connect() as connection:
            hit = connection.execute(
                """
                INSERT INTO scheduler.step (step_id, job_id, role, status, attempt, idempotency_key, document, created_at, updated_at)
                VALUES (%(id)s, %(job)s, %(role)s, %(status)s, %(attempt)s, %(key)s, %(document)s,
                        %(created)s::timestamptz, %(updated)s::timestamptz)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING step_id
                """,
                {
                    "id": str(step["step_id"]),
                    "job": str(step["job_id"]),
                    "role": str(step["role"]),
                    "status": str(step["status"]),
                    "attempt": int(step.get("attempt") or 0),
                    "key": str(step["idempotency_key"]),
                    "document": json.dumps(step.get("document") or {}, ensure_ascii=False),
                    "created": step.get("created_at"),
                    "updated": step.get("updated_at"),
                },
            ).fetchone()
            stored = connection.execute(
                "SELECT * FROM scheduler.step WHERE idempotency_key = %(key)s", {"key": str(step["idempotency_key"])}
            ).fetchone()
        document = _step_document(stored) if stored else dict(step)
        return document, hit is not None

    def _commit_charge(self, charge: dict[str, Any], job: dict[str, Any], expected_revision: int) -> tuple[dict[str, Any], bool]:
        """同一把 charge 键只可能生效一次：已存在就原样返回，既不重复扣费也不重复抬轮次。"""
        with self._connect() as connection:
            hit = connection.execute(
                """
                INSERT INTO scheduler.charge (charge_id, job_id, idempotency_key, round_idx, tokens, document, created_at)
                VALUES (%(id)s, %(job)s, %(key)s, %(round)s, %(tokens)s, %(document)s, %(created)s::timestamptz)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING charge_id
                """,
                {
                    "id": str(charge["charge_id"]),
                    "job": str(charge["job_id"]),
                    "key": str(charge["idempotency_key"]),
                    "round": int(charge["round_idx"]),
                    "tokens": int(charge["tokens"]),
                    "document": json.dumps(charge.get("document") or {}, ensure_ascii=False),
                    "created": charge.get("created_at"),
                },
            ).fetchone()
            stored = connection.execute(
                "SELECT * FROM scheduler.charge WHERE idempotency_key = %(key)s", {"key": str(charge["idempotency_key"])}
            ).fetchone()
            if hit is None:
                return dict(stored or charge), False
            params = self._job_sql(job)
            params["tokens_spent"] = int(job.get("tokens_spent") or 0) + int(charge["tokens"])
            params["round_count"] = max(int(job.get("round_count") or 0), int(charge["round_idx"]) + 1)
            params["revision"] = int(expected_revision) + 1
            params["updated_at"] = charge.get("created_at")
            advanced = connection.execute(
                """
                UPDATE scheduler.job
                   SET tokens_spent = %(tokens_spent)s, round_count = %(round_count)s,
                       status = %(status)s, revision = %(revision)s, document = %(document)s,
                       updated_at = %(updated_at)s::timestamptz
                 WHERE job_id = %(id)s AND revision = %(expected)s
                """,
                {
                    **params,
                    "expected": int(expected_revision),
                    "updated_at": charge.get("created_at"),
                },
            )
            if int(getattr(advanced, "rowcount", 0) or 0) != 1:
                raise SchedulerConflict("并发写入抢先：扣费与轮次未在同一修订号上落账，本轮重放即安全收敛")
            current = connection.execute("SELECT value FROM scheduler.setting WHERE key = 'budget'").fetchone()
            budget = dict((current or {}).get("value") or {})
            budget["tokens_spent"] = int(budget.get("tokens_spent") or 0) + int(charge["tokens"])
            connection.execute(
                """
                INSERT INTO scheduler.setting (key, value, updated_at)
                VALUES ('budget', %(value)s, %(at)s::timestamptz)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
                """,
                {"value": json.dumps(budget, ensure_ascii=False), "at": charge.get("created_at")},
            )
        return dict(charge), True

    def _claim(self, worker: str, moment: str, *, skip_regular: bool) -> dict[str, Any] | None:
        filters = ["status = 'queued'"]
        params: dict[str, Any] = {"worker": worker, "at": moment}
        if skip_regular:
            # 预算熔断只停常规批次：高优事件（紧急安全 / Schema 兼容性）继续被领取（§5.6）。
            filters.append("priority = 'high'")
        with self._connect() as connection:
            row = connection.execute(
                f"""
                SELECT job_id FROM scheduler.job
                 WHERE {' AND '.join(filters)}
                 ORDER BY CASE priority WHEN 'high' THEN 0 ELSE 1 END, created_at
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED
                """
            ).fetchone()
            if row is None:
                return None
            hit = connection.execute(
                """
                UPDATE scheduler.job
                   SET status = 'running', lease_worker = %(worker)s, heartbeat_at = %(at)s::timestamptz,
                       revision = revision + 1, updated_at = %(at)s::timestamptz,
                       -- jsonb 构造函数不吃未定型参数：不带 ::text 时 PostgreSQL 报
                       -- "could not determine data type of parameter"，Worker 在库里跑不动。
                       document = document || jsonb_build_object('updated_at', %(at)s::text, 'lease_worker', %(worker)s::text)
                 WHERE job_id = %(id)s
                RETURNING *
                """,
                {"id": str(row["job_id"]), **params},
            ).fetchone()
        return self._job_row(hit) if hit else None

    def _abandon_stale(self, seconds: float, moment: str) -> list[str]:
        with self._connect() as connection:
            # 心跳与判龄必须落在同一个时钟域：心跳写的是 tick 时刻（模拟时钟下可能是历史时间），
            # 若这里改用 PostgreSQL 的 now()，把 ONTOLOGY_DEMO_CLOCK 固定在过去的演示里，
            # 每个还在跑的租约都会被判成失联，租约机制形同虚设，两枚 Worker 会同时驱动同一任务。
            rows = connection.execute(
                """
                SELECT job_id FROM scheduler.job
                 WHERE status = 'running'
                   AND COALESCE(heartbeat_at, updated_at) < %(at)s::timestamptz - make_interval(secs => %(secs)s)
                 FOR UPDATE SKIP LOCKED
                """,
                {"at": moment, "secs": float(seconds)},
            ).fetchall()
            reclaimed: list[str] = []
            for row in rows:
                connection.execute(
                    """
                    UPDATE scheduler.job
                       SET status = 'queued', lease_worker = '', heartbeat_at = NULL,
                           revision = revision + 1, updated_at = %(at)s::timestamptz,
                           document = document || jsonb_build_object(
                               'notes',
                               COALESCE(document -> 'notes', '[]'::jsonb) ||
                               jsonb_build_array(%(note)s::text)
                           )
                     WHERE job_id = %(id)s
                    """,
                    {
                        "id": str(row["job_id"]),
                        "at": moment,
                        "note": f"Worker 失联超过 {int(seconds)}s，任务已回收重排（幂等键保证不重复扣费）",
                    },
                )
                reclaimed.append(str(row["job_id"]))
        return reclaimed


def _document_of(row: Mapping[str, Any]) -> dict[str, Any]:
    """落库文档：剔除由列承载的权威字段，避免同一事实两处存在。"""
    skip = set(JOB_COLUMNS) | {"steps", "approvals", "approval_gate", "created_at", "updated_at"}
    return {key: value for key, value in dict(row).items() if key not in skip}


def _step_document(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "step_id": str(row["step_id"]),
        "job_id": str(row["job_id"]),
        "role": str(row["role"]),
        "status": str(row["status"]),
        "attempt": int(row["attempt"] or 0),
        "idempotency_key": str(row["idempotency_key"]),
        "created_at": _ts(row.get("created_at")),
        **dict(row.get("document") or {}),
    }


def _ts(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="seconds")
    return str(value)


def _seconds_between(earlier: str | None, later: str) -> float:
    first = _parse(earlier)
    second = _parse(later)
    if first is None or second is None:
        return 0.0
    return (second - first).total_seconds()


def _days_between(earlier: Any, later: datetime) -> float:
    first = _parse(str(earlier or ""))
    if first is None:
        return float("inf")
    reference = later if later.tzinfo else later.replace(tzinfo=timezone.utc)
    return max(0.0, (reference - first).total_seconds() / 86400.0)


def _parse(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _default_settings(seed: SchedulerSeed) -> dict[str, Any]:
    budget = dict(seed.budget)
    budget["tokens_spent"] = 0
    # 预算周期跟着种子的演示锚点走：熔断说的是"月度"额度，周期必须和模拟时钟同源，
    # 否则一 bootstrap 就把额度记在一个还没开始的月份里，跨月结转永远不会发生。
    budget["cycle"] = str(seed.checkpoint.get("last_checkpoint_at") or "")[:7] or str(budget.get("cycle") or "")
    return {
        "budget": budget,
        "checkpoint": dict(seed.checkpoint),
        "clock": {"source": "server-configured", "note": str(seed.authority.get("clock_source") or "")},
        "eval_assets": {},
        "age_evaluation": {},
        "release_binding": dict(seed.release_binding),
        "supervisor": {"roles": list(contracts.SUPERVISOR_ROLES), "seed_version": seed.version},
        "seed_version": seed.version,
    }


def make_scheduler_ledger(settings: Settings, *, writer: bool = False) -> Any:
    """组合根：离线 Worker 用 demo_evolution DSN，HTTP 面用 demo_release DSN（受控列写），
    没有 PostgreSQL 时回退内存种子——selfcheck 与单测在同一套状态机上跑通。
    """
    if not settings.scheduler_seed_file.exists():
        raise SchedulerInvisible(f"调度种子缺失: {settings.scheduler_seed_file}")
    from .seed import audit_seed, load_scheduler_seed

    seed = load_scheduler_seed(settings)
    problems = audit_seed(seed)
    if problems:
        raise SchedulerInvalid("调度种子未通过结构自检: " + "；".join(problems[:6]))
    if settings.store_backend == "postgres":
        if writer:
            if not settings.evolution_database_url:
                raise SchedulerForbidden(
                    "离线调度写侧需要 ONTOLOGY_EVOLUTION_DATABASE_URL（demo_evolution）：轮次推进、扣费与"
                    "发布放量只在常驻 Worker / 一次性服务里执行，请把本命令交给 scheduler-worker 运行。"
                )
            return PostgresSchedulerLedger.connect(settings.evolution_database_url, seed, writer=True)
        if settings.release_database_url:
            return PostgresSchedulerLedger.connect(settings.release_database_url, seed, writer=False)
    return InMemorySchedulerLedger.from_seed(seed, writer=writer)


__all__ = [
    "IDEMPOTENCY_MAX",
    "IDEMPOTENCY_MIN",
    "InMemorySchedulerLedger",
    "JOB_COLUMNS",
    "PostgresSchedulerLedger",
    "RUN_STALE_SECONDS",
    "SETTING_KEYS",
    "body_hash",
    "make_scheduler_ledger",
    "new_job_id",
    "now_iso",
    "replay_guard",
    "steps_for_role",
    "worker_plane_identity",
]
