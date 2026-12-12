"""混合触发、模拟时钟与预算熔断（§5.6）：判定读服务端账本，调用方只能声明"发生了什么"。

规格要求的三类触发通道在这里各自有可复算的判定式，且**只有这一处实现**——HTTP 受理、常驻
Worker 自检、CLI 核验与单测都调用同一组函数，因此"页面显示未达阈值"与"Worker 不领常规批次"
不可能各说一套：

* **常规批次**：累计新增有效轨迹 ≥ 30 条 **或** 距上次 Checkpoint ≥ 7 天
  （:func:`agent_ontology_rsi.scheduler.contracts.regular_batch_due`）；
* **高优事件**：Schema DDL 变更、核心指标口径发布直接进高优；单业务域准确率骤降须**严格 > 5 pp**
  （事件台账里的实测数字来自版本化种子，请求体自带的声明值只作载荷并被服务端实测值比对留痕）；
* **预算熔断**：最多 8 轮、月度离线 Token 预算达 80% 置 ``warning_active``、达 100% 置
  ``paused_regular``——熔断只停常规批次，紧急安全 / Schema 兼容性校验继续（规格的明确保留项）；
  预算周期按服务端时钟的 ``YYYY-MM`` 结转（:func:`roll_budget_cycle`），跨月才清零。

模拟时钟按 **环境配置 → 离线 CLI 落库 → 真实墙钟** 三级取值：``ONTOLOGY_DEMO_CLOCK`` 与
``scheduler-tick --at`` 都是服务端侧输入，请求体/查询串/请求头里没有任何字段能自带时刻；
把 ``--at`` 的结果持久化到 ``scheduler.setting`` 是为了让 API 容器与 Worker 容器**判同一时刻**，
否则 24 小时灰度观察会在两个进程里得出两个结论。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping

from ..runtime import Settings, clock_now, parse_clock
from . import contracts
from .contracts import SchedulerInvalid


def current_moment(settings: Settings, ledger: Any = None) -> tuple[datetime, str]:
    """服务端时钟（返回 (时刻, 来源)）：环境注入优先，其次离线 CLI 落库的模拟时刻，最后墙钟。"""
    if settings.demo_clock:
        return parse_clock(settings.demo_clock), "env:ONTOLOGY_DEMO_CLOCK"
    if ledger is not None:
        stored = ledger.setting("clock") or {}
        value = str(stored.get("value") or "").strip()
        if value:
            try:
                return parse_clock(value), "offline-cli:scheduler.setting.clock"
            except ValueError as error:
                raise SchedulerInvalid(f"落库的模拟时钟不可解析: {value}") from error
    return clock_now(settings), "wall-clock"


def advance_clock(ledger: Any, moment: datetime) -> dict[str, Any]:
    """离线链路推进模拟时钟（只有 bootstrap/tick 调用；HTTP 面无路径可写这里）。"""
    value = moment.astimezone(timezone.utc).isoformat(timespec="seconds")
    return ledger.write_settings(
        {"clock": {"value": value, "source": "offline-cli:scheduler-tick --at", "note": "模拟时钟由离线 CLI 推进"}},
        moment=moment,
    ).get("clock") or {}


def roll_budget_cycle(ledger: Any, moment: datetime) -> dict[str, Any] | None:
    """月度预算随服务端模拟时钟跨月结转：跨月是熔断唯一的可复现恢复动作。

    熔断文案说的是**月度**预算，若预算周期不跟着 ``--at`` 走，演示现场一旦触顶就永久停摆、
    且没有任何受控入口能恢复。设置行只有离线链路可写（HTTP 面无路径改这里），因此结转放在
    Worker 的触发发射端，读侧（概览 / 判定）继续读同一份 ``scheduler.setting("budget")``。
    """
    budget = dict(ledger.setting("budget") or {})
    cycle = str(budget.get("cycle") or "")
    wanted = moment.astimezone(timezone.utc).strftime("%Y-%m")
    if not cycle:
        ledger.write_settings({"budget": {**budget, "cycle": wanted}}, moment=moment)
        return None
    if wanted <= cycle:
        # 同月或时钟回拨都不结转：只有真的走进下一个自然月，才有权清零月度额度。
        return None
    spent = int(budget.get("tokens_spent") or 0)
    ledger.write_settings({"budget": {**budget, "cycle": wanted, "tokens_spent": 0}}, moment=moment)
    return {"from_cycle": cycle, "to_cycle": wanted, "carried_tokens": spent}


@dataclass(frozen=True)
class TriggerPlan:
    """一次调度巡检的结论：该不该开批、开什么优先级、被什么挡住。"""

    regular: dict[str, Any]
    events: list[dict[str, Any]]
    budget: dict[str, Any]
    queued: int

    @property
    def due(self) -> bool:
        return bool(self.regular["due"] and not self.budget["paused_regular"]) or any(
            row["due"] for row in self.events
        )

    def as_dict(self) -> dict[str, Any]:
        regular = dict(self.regular or {})
        return {
            # 阈值平铺在顶层：概览页要直接读"30 条 / 7 天 / 5 pp"这三个数，不必再钻进 regular_batch。
            "trajectory_threshold": int(regular.get("trajectory_threshold") or contracts.TRAJECTORY_THRESHOLD),
            "trajectories_since_checkpoint": int(regular.get("trajectories_since_checkpoint") or regular.get("valid_trajectories") or 0),
            "days_threshold": int(regular.get("days_threshold") or contracts.DAYS_THRESHOLD),
            "days_since_checkpoint": float(regular.get("days_since_checkpoint") or 0.0),
            "accuracy_drop_threshold_pp": float(contracts.ACCURACY_DROP_PP_THRESHOLD),
            "max_rounds": int(contracts.MAX_ROUNDS),
            "regular_batch": self.regular,
            "high_priority_events": self.events,
            "budget": self.budget,
            "queued_jobs": self.queued,
            "due": self.due,
            "clock_note": "时刻来自服务端配置或离线 CLI，调用方不能自带",
        }


def plan_triggers(ledger: Any, *, moment: datetime) -> TriggerPlan:
    """混合触发巡检：读账本里的轨迹计数、Checkpoint 与事件台账，给出可直接渲染的判定。"""
    checkpoint = dict(ledger.checkpoint())
    per_domain = dict(checkpoint.get("valid_trajectories") or {})
    total = int(checkpoint.get("total_valid_trajectories") or sum(int(value) for value in per_domain.values()))
    days = _days_since(checkpoint.get("last_checkpoint_at"), moment)
    regular = contracts.regular_batch_due(valid_trajectories=total, days_since_checkpoint=days)
    regular["per_domain_trajectories"] = per_domain
    regular["last_checkpoint_at"] = checkpoint.get("last_checkpoint_at")
    if regular["due"] and ledger.budget()["paused_regular"]:
        regular["blocked_by_budget"] = True
        regular["reason"] += "；但月度预算已熔断，常规批次本轮不排"
    events: list[dict[str, Any]] = []
    for row in ledger.seed.events:
        drop = row.get("measured_drop_pp")
        verdict = contracts.high_priority_due(
            event_type=str(row.get("event_type") or ""),
            accuracy_drop_pp=float(drop) if drop is not None else None,
        )
        events.append(
            {
                "event_id": str(row.get("id") or ""),
                "event_type": str(row.get("event_type") or ""),
                "domain": str(row.get("domain") or ""),
                "label": str(contracts.DOMAIN_LABELS.get(str(row.get("domain") or ""), "")),
                "detected_at": row.get("detected_at"),
                "measured_drop_pp": float(drop or 0.0),
                "sample_tasks": int(row.get("sample_tasks") or 0),
                "detail": str(row.get("detail") or ""),
                **verdict,
            }
        )
    events.sort(key=lambda row: (not row["due"], str(row.get("detected_at") or "")))
    queued = len(ledger.jobs(status=("queued",), limit=200))
    return TriggerPlan(regular=regular, events=events, budget=ledger.budget(), queued=queued)


def _days_since(value: Any, moment: datetime) -> float:
    text = str(value or "").strip()
    if not text:
        return float("inf")
    try:
        started = parse_clock(text)
    except ValueError:
        return float("inf")
    reference = moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)
    return max(0.0, (reference - started).total_seconds() / 86400.0)


def domain_daily_projection(ledger: Any) -> list[dict[str, Any]]:
    """四域日准确率序列 + 骤降判定（页面曲线与触发判定共用同一份数字）。"""
    rows: list[dict[str, Any]] = []
    for row in ledger.seed.domain_daily:
        domain = str(row.get("domain") or "")
        drop = float(row.get("drop_pp") or 0.0)
        accuracy = float(row.get("accuracy_percent") or 0.0)
        previous = float(row.get("previous_accuracy_percent") or accuracy)
        verdict = contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=drop)
        rows.append(
            {
                "domain": domain,
                "label": str(row.get("label") or contracts.DOMAIN_LABELS.get(domain, domain)),
                "accuracy_percent": accuracy,
                "previous_accuracy_percent": previous,
                "drop_pp": drop,
                "sample_tasks": int(row.get("sample_tasks") or 0),
                "series": [previous, accuracy],
                "threshold_pp": contracts.ACCURACY_DROP_PP_THRESHOLD,
                "high_priority": bool(verdict["due"]),
                "note": str(row.get("note") or ""),
            }
        )
    return rows


def budget_projection(ledger: Any, *, moment: datetime) -> dict[str, Any]:
    """预算面板：三态熔断 + 每轮成本口径 + 剩余可跑轮次（熔断判定的可读版本）。"""
    state = ledger.budget()
    cost = int(state.get("round_token_cost") or contracts.ROUND_TOKEN_COST)
    remaining_rounds = max(0, state["remaining_tokens"] // cost) if cost else 0
    jobs = ledger.jobs(limit=200)
    return {
        **state,
        "round_token_cost": cost,
        "max_rounds": contracts.MAX_ROUNDS,
        "remaining_rounds_affordable": remaining_rounds,
        "spent_by_job": {
            "total_tokens": sum(int(row.get("tokens_spent") or 0) for row in jobs),
            "max_round_reached": max((int(row.get("round_count") or 0) for row in jobs), default=0),
            "rounds_exhausted_jobs": sum(
                1 for row in jobs if contracts.rounds_exhausted(int(row.get("round_count") or 0))
            ),
        },
        "observed_at": moment.astimezone(timezone.utc).isoformat(timespec="seconds"),
    }


__all__ = [
    "TriggerPlan",
    "advance_clock",
    "budget_projection",
    "current_moment",
    "domain_daily_projection",
    "plan_triggers",
    "roll_budget_cycle",
]
