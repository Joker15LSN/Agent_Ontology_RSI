"""调度面与 Version Center 的桥：版本视图与 5 分钟内实测回滚只认同一份发布账本。

D08 不再另立一套"调度侧的发布状态"——基线/候选/灰度/稳定/回滚全部读
:mod:`agent_ontology_rsi.release_center.ledger` 的同一份账本（迁移 0017 只给 `demo_release`
开了 `scheduler.*` 的窄列写权限，发布账本本身的写入仍走迭代 6 的规则）。这样
`GET /api/scheduler/versions` 与 Version Center 页面不可能给出两个答案，回滚也不可能只回滚一半。

回滚的口径（§6.1）：
* **授权**：只认发布经理 / 口径权威（:data:`release_center.grants.ROLLBACK_ROLES`）；
* **实测**：`rollback_duration_ms` 是同一次调用里实测的控制面耗时（读账本 → 两行权重配平 +
  状态回填 + 审计落库 → 复读路由生效），不是 SLA 的抄写；SLA 判定另有 `sla_seconds` 与
  `within_sla` 两个字段，验收侧还会独立复测"从发起到在线请求命中旧包"的端到端耗时；
* **生效范围**：在线路由立即回到旧稳定发布包，**在飞会话仍绑流开始时的快照**
  （:mod:`release_center.routing` 的既有语义，一次运行只在 start 解析一次）；
* **幂等**：同键同体重放返回同一动作，并复用首次落库的实测耗时——重放不会伪造第二次"回滚很快"。
"""

from __future__ import annotations

import random
import time
from datetime import datetime
from typing import Any, Mapping, Sequence

from ..release_center import ledger as release_ledgers
from ..release_center import routing
from ..release_center.contracts import RollbackRequest as ReleaseRollbackRequest
from ..release_center.contracts import RolloutRequest
from ..release_center.contracts import rollback_destination
from ..release_center.grants import may_rollback
from ..runtime import Settings
from . import contracts
from .contracts import SchedulerConflict, SchedulerInvisible, SchedulerInvalid

ROUTE_PROBE_SEED = "d08-route-probe"


def make_release_ledger(settings: Settings, *, offline: bool = False) -> Any:
    """发布账本入口（离线 Worker 需要发布写身份，HTTP 面用在线身份）。

    迭代 6 的 ``offline=True`` 约定是"引导进程＝属主链 DATABASE_URL"，而迭代 8 的常驻 Worker 复用
    api 镜像、DATABASE_URL 是 ``demo_app``（对 versioncenter 只有 SELECT，见 0013 的收权）。发布阶梯
    的写入权在 ``demo_release``（0011/0012 的授权矩阵：合法发布动作的 UPDATE＋幂等键），所以离线侧
    在这里显式改走发布身份串——与 Version Center 的合法发布路径同一份凭据，不是新开一条写面。
    """
    if offline and settings.store_backend == "postgres" and settings.release_database_url:
        return release_ledgers.PostgresReleaseLedger(str(settings.release_database_url))
    return release_ledgers.make_ledger(settings, offline=offline)


def active_release_id(rows: Sequence[Mapping[str, Any]]) -> str:
    stable = next((row for row in rows if str(row.get("status") or "") == "stable"), None)
    return str(stable["id"]) if stable else ""


def canary_release_id(rows: Sequence[Mapping[str, Any]]) -> str:
    canary = next(
        (row for row in rows if str(row.get("status") or "") == "canary" and int(row.get("weight_percent") or 0) > 0),
        None,
    )
    return str(canary["id"]) if canary else ""


def route_probe(rows: Sequence[Mapping[str, Any]], release_id: str) -> str:
    """为该发布挑一个确定性的灰度探针题，用于实测"路由是否已经生效"。"""
    row = next((item for item in rows if str(item.get("id")) == str(release_id)), None)
    questions = [str(qid) for qid in (row or {}).get("canary_questions") or []]
    if questions:
        return questions[0]
    return f"{release_id or 'release'}:probe"


def routing_view(ledger_rows: Sequence[Mapping[str, Any]], question_id: str) -> dict[str, Any]:
    """同一题面在当前账本下解析到的发布，外加"当前谁承接全量流量"。

    ``path`` 沿用在线路由器的三档语义（命中灰度 / 晋升后换绑 / 仍绑登记发布包）；本桥不读
    题库登记表，所以换绑判定按 ``serving_bundle=None`` 走"稳定发布自带的灰度题"这一支。
    ``serving_*`` 说的是当前权重最高的 ``stable`` 行——回滚是否立即生效读这组字段：
    单题探针会因为没被灰度抽中而看不见变化，把探针的"没命中"当成"没回滚"是假失败。
    """
    rng = random.Random(f"{ROUTE_PROBE_SEED}:{question_id}")
    hit = routing.pick_canary(ledger_rows, question_id, rng=rng)
    stable_rows = [row for row in ledger_rows if str(row.get("status") or "") == "stable"]
    serving = max(stable_rows, key=lambda row: int(row.get("weight_percent") or 0), default=None)
    serving_view = {
        "serving_release_id": str(serving["id"]) if serving else "",
        "serving_status": str(serving.get("status") or "") if serving is not None else "",
        "serving_weight_percent": int(serving.get("weight_percent") or 0) if serving is not None else 0,
    }
    if hit is not None:
        return {
            "question_id": question_id,
            "release_id": str(hit["id"]),
            "status": str(hit.get("status")),
            "weight_percent": int(hit.get("weight_percent") or 0),
            "bundle": str((hit.get("anchors") or {}).get("release_bundle_id") or hit["id"]),
            "path": "canary",
            **serving_view,
        }
    effective = routing.pick_effective_stable(ledger_rows, question_id, serving_bundle=None)
    if effective is None:
        return {
            "question_id": question_id,
            "release_id": "",
            "status": "baseline",
            "weight_percent": 0,
            "bundle": "",
            "path": "d01-baseline",
            **serving_view,
        }
    return {
        "question_id": question_id,
        "release_id": str(effective["id"]),
        "status": str(effective.get("status")),
        "weight_percent": int(effective.get("weight_percent") or 0),
        "bundle": str((effective.get("anchors") or {}).get("release_bundle_id") or effective["id"]),
        "path": "effective-stable",
        **serving_view,
    }


def version_entries(
    rows: Sequence[Mapping[str, Any]],
    *,
    active: str,
    policy: Mapping[str, Any],
    roles: Sequence[str] = (),
    binding: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """版本历史行的唯一构造处：Version Center 的列表、``GET /versions`` 的 history、回滚响应里的
    ``release`` 对象都走这里，避免同一行版本在两个入口拼出两种形状。"""
    binding = dict(binding or {})
    entries: list[dict[str, Any]] = []
    for row in rows:
        # 落点可用性用发布账本自己的挑选函数判定，和 run_rollback 的写侧走同一条规则：页面亮起的
        # 按钮必须可执行，灰掉的按钮必须真的无处可落。登记的基线只是优先落点——它恰好就是这一行时
        # 要退回"扫一遍可恢复的旧稳定/退役包"，否则最该点回滚的活跃行会被自己灰掉。
        wanted = policy["target_release_id"] if policy["target_release_id"] != str(row["id"]) else ""
        destination = rollback_destination(rows, {**dict(row), "target_release_id": wanted})
        item = contracts.version_row(
            dict(row),
            active_release_id=active,
            rollback_target_available=destination is not None,
        )
        item["rollback_target_release_id"] = str(destination["id"]) if destination else ""
        item["can_rollback"] = bool(item["can_rollback"]) and (not roles or may_rollback(dict(row), roles))
        item["is_baseline"] = str(row["id"]) == str(binding.get("baseline_release_id") or "")
        item["is_candidate"] = str(row["id"]) == str(binding.get("candidate_release_id") or "")
        entries.append(item)
    entries.sort(key=lambda item: (-int(item["weight_percent"] or 0), str(item["release_id"])))
    return entries


def versions_projection(
    settings: Settings,
    scheduler_ledger: Any,
    *,
    roles: Sequence[str] = (),
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """版本视图：基线/候选绑定 + 每条版本历史 + 服务端 can_rollback + 当前路由归属。"""
    ledger = release_ledger or make_release_ledger(settings)
    rows = ledger.rows()
    binding = dict(scheduler_ledger.setting("release_binding") or {})
    if not binding:
        binding = dict(scheduler_ledger.seed.release_binding)
    active = active_release_id(rows)
    policy = rollback_policy(scheduler_ledger)
    versions = version_entries(rows, active=active, policy=policy, roles=roles, binding=binding)
    probe = route_probe(rows, str(binding.get("candidate_release_id") or "") or active)
    return {
        "baseline_release_id": str(binding.get("baseline_release_id") or ""),
        "candidate_release_id": str(binding.get("candidate_release_id") or ""),
        # 契约键：没有在服务态的稳定发布包时是 null，而不是空串。
        "active_release_id": active or None,
        "canary_release_id": canary_release_id(rows),
        # history 与 versions 是同一份列表的两个契约名（Version Center 用 versions，共享契约用 history）。
        "history": versions,
        "versions": versions,
        "routing": routing_view(rows, probe),
        "rollback": rollback_policy(scheduler_ledger),
        "weights_sum_percent": sum(int(row.get("weight_percent") or 0) for row in rows if str(row.get("status") or "") in ("stable", "canary")),
        "source": "release_center.ledger（与 Version Center 同源，不存在第二套发布账本）",
    }


def rollback_policy(scheduler_ledger: Any) -> dict[str, Any]:
    demo = dict(scheduler_ledger.seed.demo or {})
    rollback = dict(demo.get("rollback") or {})
    return {
        "target_release_id": str(rollback.get("target_release_id") or scheduler_ledger.seed.release_binding.get("baseline_release_id") or ""),
        "sla_seconds": int(rollback.get("sla_seconds") or 300),
        "roles": list(contracts.ROLLBACK_ROLES),
        "in_flight_sessions": str(rollback.get("in_flight_sessions") or "在飞会话仍绑流开始时的快照"),
        "note": "回滚由授权身份触发，控制面立即生效；实测耗时随审计落库",
    }


def _last_rollback_measurement(scheduler_ledger: Any, release_id: str) -> tuple[int | None, int | None, str | None]:
    """取首条回滚审计的实测耗时（ms + 亚毫秒精度）：重放复用同一份证据，不另测一次。"""
    for audit in scheduler_ledger.audits(None, limit=60):
        if str(audit.get("action")) != "release:rollback":
            continue
        document = dict(audit.get("document") or {})
        if release_id and str(audit.get("release_id") or "") not in ("", release_id):
            continue
        duration = document.get("rollback_duration_ms")
        if duration is not None:
            microseconds = dict(document.get("detail") or {}).get("rollback_duration_us")
            return int(duration), (int(microseconds) if microseconds is not None else None), str(audit.get("created_at") or "")
    return None, None, None


def run_rollback(
    settings: Settings,
    scheduler_ledger: Any,
    request: contracts.RollbackRequest,
    *,
    actor: dict[str, Any],
    roles: Sequence[str],
    idempotency_key: str,
    moment: datetime,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """授权一键回滚，并把实测耗时同时写进发布审计与调度审计（同一动作、同一份证据）。"""
    ledger = release_ledger or make_release_ledger(settings)
    rows = ledger.rows()
    release_id = str(request.release_id or "") or canary_release_id(rows) or active_release_id(rows)
    if not release_id:
        raise SchedulerInvisible("当前没有在服务态的发布可供回滚")
    current = next((row for row in rows if str(row["id"]) == release_id), None)
    if current is None:
        raise SchedulerInvisible(f"发布 {release_id} 不可见")
    job_id = str(request.job_id or "")
    if not job_id:
        job_id = next(
            (row["id"] for row in scheduler_ledger.jobs(limit=200) if str(row.get("release_bundle_id") or "") == release_id),
            "",
        )
    policy = rollback_policy(scheduler_ledger)
    probe = route_probe(rows, release_id)
    before = routing_view(rows, probe)
    replayed = any(
        str(entry.get("action")) == "rollback" and str(entry.get("idempotency_key") or "") == idempotency_key
        for entry in (current.get("decisions") or [])
    )
    if replayed:
        # 重放复用首次实测：同一动作只有一个耗时，第二次"回滚很快"是伪造的数字。
        recorded, recorded_us, _at = _last_rollback_measurement(scheduler_ledger, release_id)
        duration_ms = int(recorded or 0)
        duration_us = int(recorded_us) if recorded_us is not None else duration_ms * 1000
        rows_after = ledger.rows()
        after = routing_view(rows_after, probe)
    else:
        started = time.perf_counter()
        ledger.rollback(
            release_id,
            ReleaseRollbackRequest(
                target_release_id=request.target_release_id or policy["target_release_id"],
                expected_revision=request.expected_revision,
                reason=request.reason,
            ),
            actor=actor,
            roles=roles,
            idempotency_key=idempotency_key,
        )
        rows_after = ledger.rows()
        after = routing_view(rows_after, probe)
        # 耗时口径 = 控制面状态落库 + 路由生效复读，与页面/审计里的数字同源，不含任何编排等待。
        elapsed = time.perf_counter() - started
        duration_ms = int(round(elapsed * 1000))
        duration_us = max(1, int(round(elapsed * 1_000_000)))
    restored = str(after.get("serving_release_id") or "")
    payload = {
        "job_id": job_id,
        "release_id": release_id,
        "target_release_id": restored or policy["target_release_id"],
        "rollback_duration_ms": duration_ms,
        "rollback_duration_us": duration_us,
        "sla_seconds": policy["sla_seconds"],
        "within_sla": duration_ms <= policy["sla_seconds"] * 1000,
        "replayed": replayed,
        "routing_before": before,
        "routing_after": after,
        "effective_back_to_baseline": bool(restored) and restored != release_id,
        "in_flight_sessions": policy["in_flight_sessions"],
        "measured_by": "scheduler/release.run_rollback（服务端实测，调用方不可自带）",
    }
    audit = scheduler_ledger.record_rollback(
        request,
        job_id=job_id,
        actor=actor,
        roles=roles,
        idempotency_key=idempotency_key,
        release_id=release_id,
        duration_ms=duration_ms,
        moment=moment,
        detail={
            "routing_before": before,
            "routing_after": after,
            "target_release_id": payload["target_release_id"],
            "reason": request.reason,
            "rollback_duration_us": duration_us,
        },
    )
    # 契约视图：release = 回滚后真正在服务的那一行版本（与 Version Center 同一份行构造），
    # previous_release_id = 被撤下来的那一包，audit_id = 这次回滚的调度审计号（同键重放复用首条）。
    binding = dict(scheduler_ledger.setting("release_binding") or scheduler_ledger.seed.release_binding)
    serving_id = restored or payload["target_release_id"]
    history = version_entries(rows_after, active=restored, policy=policy, roles=roles, binding=binding)
    payload["release"] = next((item for item in history if item["release_id"] == serving_id), None)
    payload["previous_release_id"] = release_id if restored and restored != release_id else None
    payload["audit_id"] = str(dict(audit or {}).get("audit_id") or "")
    return payload


def rollout(
    release_ledger: Any,
    release_id: str,
    *,
    weight_percent: int,
    expected_revision: int,
    reason: str,
    actor: dict[str, Any],
    roles: Sequence[str],
    idempotency_key: str,
) -> tuple[dict[str, Any], bool]:
    """Worker 的放量/回退入口（10% 灰度 → 24 小时后 100%）：判定与授权都在发布账本里。"""
    if weight_percent not in (0, contracts.CANARY_WEIGHT_PERCENT, 100):
        raise SchedulerInvalid(f"放量权重只允许 0 / {contracts.CANARY_WEIGHT_PERCENT} / 100（受控灰度阶梯）")
    return release_ledger.rollout(
        release_id,
        RolloutRequest(weight_percent=weight_percent, expected_revision=expected_revision, reason=reason),
        actor=actor,
        roles=roles,
        idempotency_key=idempotency_key,
    )


def resolve_release(settings: Settings, scheduler_ledger: Any, release_ledger: Any | None = None) -> dict[str, Any]:
    """把种子登记的基线/候选解析成真实发布行；缺失即拒绝推进（不臆造版本）。"""
    ledger = release_ledger or make_release_ledger(settings)
    binding = dict(scheduler_ledger.setting("release_binding") or scheduler_ledger.seed.release_binding)
    candidate = ledger.get(str(binding.get("candidate_release_id") or ""))
    baseline = ledger.get(str(binding.get("baseline_release_id") or ""))
    if candidate is None or baseline is None:
        raise SchedulerConflict(
            f"发布绑定在 Version Center 中不存在: baseline={binding.get('baseline_release_id')} "
            f"candidate={binding.get('candidate_release_id')}"
        )
    return {"binding": binding, "candidate": candidate, "baseline": baseline, "rows": ledger.rows()}


__all__ = [
    "ROUTE_PROBE_SEED",
    "active_release_id",
    "canary_release_id",
    "make_release_ledger",
    "resolve_release",
    "rollback_policy",
    "routing_view",
    "rollout",
    "route_probe",
    "run_rollback",
    "versions_projection",
]
