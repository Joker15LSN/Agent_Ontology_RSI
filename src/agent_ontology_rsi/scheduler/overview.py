"""调度台概览投影：一份概览 = 版本化种子 + 调度账本 + 发布账本，绝不另立数据源。

``GET /api/scheduler/overview`` 与 ``scheduler-verify`` 读的是同一个函数，因此"页面上看到的
阈值/预算/题库/AGE 结论"与"CLI 核验打印的数字"不可能分叉。判定式一律来自
:mod:`.contracts` / :mod:`.trigger` / :mod:`.supervisor` 的纯函数，本模块只做拼装与可读化。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ..runtime import Settings
from . import contracts, dag, eval_assets, release as release_bridge, supervisor, trigger as clock
from .ledger import now_iso


def overview_projection(
    settings: Settings,
    scheduler_ledger: Any,
    *,
    roles: Sequence[str] = (),
    release_ledger: Any | None = None,
    jobs_limit: int = 20,
) -> dict[str, Any]:
    """调度台首屏：时钟来源、触发判定、预算熔断、队列状态、角色契约、题库/AGE 证据、跨域演示脚本。"""
    moment, clock_source = clock.current_moment(settings, scheduler_ledger)
    seed = scheduler_ledger.seed
    stored = dict(scheduler_ledger.settings_map())
    budget = clock.budget_projection(scheduler_ledger, moment=moment)
    plan = clock.plan_triggers(scheduler_ledger, moment=moment).as_dict()
    jobs = scheduler_ledger.jobs(limit=max(1, int(jobs_limit)))
    by_status: dict[str, int] = {}
    for row in scheduler_ledger.jobs(limit=500):
        by_status[str(row.get("status") or "")] = by_status.get(str(row.get("status") or ""), 0) + 1
    versions = release_bridge.versions_projection(
        settings,
        scheduler_ledger,
        roles=roles,
        release_ledger=release_ledger,
    )
    proof = dict(stored.get("eval_assets") or {})
    age_report = dict(stored.get("age_evaluation") or {})
    asset_facts = proof or dict(eval_assets.summary())
    demo = dict(seed.demo or {})
    permissions = viewer_permissions(roles)
    return {
        "generated_at": now_iso(moment),
        # 顶层时刻与 clock.value 同源：页面任何"已观察多少小时"的派生都以它为零点。
        "clock_now": now_iso(moment),
        "clock": {
            "value": now_iso(moment),
            "source": clock_source,
            "controlled_by": "服务端配置 ONTOLOGY_DEMO_CLOCK 或离线 scheduler-tick --at；请求体/查询串/请求头一律不接受调用方自带时刻",
            "persisted": dict(stored.get("clock") or {}),
        },
        "seed_version": seed.version,
        "authority": dict(seed.authority),
        "triggers": plan,
        "domain_daily": {
            "series": clock.domain_daily_projection(scheduler_ledger),
            "threshold_pp": contracts.ACCURACY_DROP_PP_THRESHOLD,
            "note": "四域日准确率曲线与高优判定同源：曲线里的 drop_pp 就是触发判定读的那个数",
        },
        "budget": budget,
        "checkpoint": dict(scheduler_ledger.checkpoint()),
        "queue": {
            "jobs": [contracts.job_summary(row) for row in jobs],
            "by_status": by_status,
            "stale_seconds": float(seed.worker.get("stale_seconds") or 900),
            "worker_profile": str(seed.worker.get("profile") or "scheduler"),
        },
        "supervisor": {
            "roles": supervisor.role_status_projection(scheduler_ledger, ""),
            "deterministic_roles": list(contracts.DETERMINISTIC_ROLES),
            "max_attempts_per_role": int(seed.worker.get("max_attempts_per_role") or 2),
            "release_ladder": [0, contracts.CANARY_WEIGHT_PERCENT, 100],
            "note": "七角色各自带结构化输入输出契约与每步幂等键；Release Controller 为 100% 确定性程序",
        },
        "eval_assets": {
            "source": "bootstrap 落库的结构证明（与迭代 2 固定/盲测集对撞）" if proof else "轻量投影（尚未 bootstrap：跑 scheduler-bootstrap 生成对撞证明）",
            # 契约键在顶层：题库规模与分域题数是页面直接渲染的两个数，不必自己钻 proof/summary。
            "total_questions": int(asset_facts.get("total_questions") or 0),
            "domains": domain_question_counts(asset_facts),
            "proof": proof or None,
            "summary": None if proof else dict(eval_assets.summary()),
            "declared": dict(seed.question_bank),
        },
        "age_evaluation": {
            "available": bool(age_report),
            "evaluated": bool(age_report.get("decision")),
            "recommendation": str(age_report.get("decision") or "") or None,
            "max_observed_hops": _int_or_none(age_report.get("max_hops_required")),
            "rationale": contracts.note_text(age_report.get("reasons")) or None,
            "report": age_report or {"status": "not_bootstrapped"},
            "threshold_hops": int(age_report.get("threshold_hops") or contracts.AGE_THRESHOLD_HOPS),
            "note": "图规模 / 跳数阈值 / 递归 CTE 实测延迟与启用结论来自 scheduler-verify 与 overview（同一份落库报告）",
        },
        "l4_preview": l4_preview(scheduler_ledger),
        "cross_domain_demo": cross_domain_projection(scheduler_ledger, versions=versions),
        "versions": {
            "baseline_release_id": versions["baseline_release_id"],
            "candidate_release_id": versions["candidate_release_id"],
            "active_release_id": versions["active_release_id"],
            "canary_release_id": versions["canary_release_id"],
            "weights_sum_percent": versions["weights_sum_percent"],
            "routing": versions["routing"],
            "rollback": versions["rollback"],
            "source": versions["source"],
        },
        "viewer": permissions,
        # 契约把授权 flags 放在顶层 permissions：can_trigger / can_rollback / approvable_domains
        # 由服务端从 Bearer 身份算出，approvable_domains 用的就是 approvals[*].domain 那套域标识。
        "permissions": {
            "can_trigger": bool(permissions["may_trigger"]),
            "can_rollback": bool(permissions["may_rollback"]),
            "approvable_domains": list(permissions["may_approve_domains"]),
        },
        "credential_boundary": credential_boundary(scheduler_ledger),
    }


def _int_or_none(value: Any) -> int | None:
    try:
        return int(value) if value is not None and str(value) != "" else None
    except (TypeError, ValueError):
        return None


def domain_question_counts(facts: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """分域题数：键固定是四个规范域标识（缺域补 0，不让页面按 key 是否存在分支渲染）。"""
    stored = dict(facts.get("domains") or {})
    out: dict[str, dict[str, Any]] = {}
    for domain in contracts.BUSINESS_DOMAINS:
        row = dict(stored.get(domain) or {})
        out[domain] = {
            "label": str(row.get("label") or contracts.DOMAIN_LABELS.get(domain) or domain),
            "questions": int(row.get("questions") or 0),
            **{key: value for key, value in row.items() if key not in ("label", "questions")},
        }
    for domain, row in stored.items():
        if domain not in out:
            out[str(domain)] = dict(row or {})
    return out


def viewer_permissions(roles: Sequence[str]) -> dict[str, Any]:
    """把"这个角色能点哪些按钮"算在服务端：页面据 flags 渲染，不自行推断权限。

    ``may_*`` 是既有诊断键，``can_*`` / ``approvable_domains`` 是共享契约键，两者同源同判定位。
    """
    roles = [str(role) for role in roles or ()]
    may_trigger = any(role in contracts.TRIGGER_ROLES for role in roles)
    may_rollback = any(role in contracts.ROLLBACK_ROLES for role in roles)
    approve_domains = contracts.approvable_domains_for_roles(roles)
    return {
        "roles": roles,
        "may_trigger": may_trigger,
        "may_approve_domains": approve_domains,
        "may_rollback": may_rollback,
        "can_trigger": may_trigger,
        "can_rollback": may_rollback,
        "approvable_domains": approve_domains,
        "note": "触发需口径权威/发布经理/治理签批；签批只认所辖域的 Owner；回滚需发布经理或口径权威（与 Version Center 同一张授权表）",
    }


def l4_preview(scheduler_ledger: Any, *, domains: Sequence[str] | None = None) -> dict[str, Any]:
    """受控 L4 DAG 预览：四个白名单算子内选优，给出波次/关键路径/复算收益与闸门问题。"""
    seed = scheduler_ledger.seed
    chosen = dag.explore(seed.l4_templates, seed.operator_budgets, domains=list(domains or []))
    operators = {str(row.get("operator")): row for row in seed.l4_operators}
    return {
        "allowed_operators": list(contracts.L4_OPERATORS),
        "operator_budgets": [dict(row) for row in seed.l4_operators],
        "permission_tiers": {name: dag.tier_of(name) for name in contracts.L4_OPERATORS},
        "chosen": chosen or None,
        "templates": [
            {"template_id": str(row.get("id")), "title": str(row.get("title") or ""), "domains": list(row.get("domains") or []), "note": str(row.get("note") or "")}
            for row in seed.l4_templates
        ],
        "budget_ms": dag.L4_BUDGET_MS,
        "max_nodes": contracts.L4_MAX_NODES,
        "note": "收益由 dag.plan 按节点预算复算；模板宣称值只作对照，偏差超过 "
        f"{dag.SAVING_TOLERANCE_PP}pp 即判定不一致（claim_consistent=false）",
        "operator_purpose": {name: str((operators.get(name) or {}).get("purpose") or "") for name in contracts.L4_OPERATORS},
    }


def cross_domain_projection(scheduler_ledger: Any, *, versions: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """§6.1 演示脚本的当前态：对齐证据 + 双 Owner 门 + 灰度阶梯 + 回滚 SLA + 路由归属。"""
    seed = scheduler_ledger.seed
    demo = dict(seed.demo or {})
    alignment = supervisor.alignment_projection(demo)
    versions = dict(versions or {})
    canary_plan = dict(demo.get("canary") or {})
    rollback_plan = dict(demo.get("rollback") or {})
    routing = dict(versions.get("routing") or {})
    return {
        **alignment,
        "approval": {
            "required_domains": list((demo.get("approval") or {}).get("required_domains") or contracts.cross_domain_approval_required("cross_domain_roi_demo")),
            "dual_owner": str((demo.get("approval") or {}).get("dual_owner") or ""),
            "role_matrix": {domain: list(roles) for domain, roles in contracts.DOMAIN_APPROVAL_ROLES.items()},
        },
        "canary_plan": {
            "weight_percent": int(canary_plan.get("weight_percent") or contracts.CANARY_WEIGHT_PERCENT),
            "observe_hours": int(canary_plan.get("observe_hours") or contracts.CANARY_OBSERVE_HOURS),
            "checks": [str(item) if isinstance(item, str) else dict(item) for item in canary_plan.get("checks") or []],
        },
        "live": {
            "active_release_id": str(versions.get("active_release_id") or ""),
            "canary_release_id": str(versions.get("canary_release_id") or ""),
            "candidate_weight_percent": next(
                (int(item["weight_percent"]) for item in versions.get("versions") or [] if str(item["release_id"]) == str(versions.get("candidate_release_id") or "")),
                0,
            ),
            "routing": routing,
        },
        "rollback_policy": {
            "target_release_id": str(rollback_plan.get("target_release_id") or (versions.get("rollback") or {}).get("target_release_id") or ""),
            "sla_seconds": int(rollback_plan.get("sla_seconds") or 300),
            "in_flight_sessions": str(rollback_plan.get("in_flight_sessions") or ""),
            "roles": list(contracts.ROLLBACK_ROLES),
            "measured_field": "rollback_duration_ms（服务端同一次调用内实测，重放复用首次测量）",
        },
    }


def credential_boundary(scheduler_ledger: Any) -> dict[str, Any]:
    """把"谁能写什么"写在响应里：在线面只受理与签批，扣费/放量只在离线 Worker 身份里发生。"""
    writer = bool(getattr(scheduler_ledger, "offline", False))
    return {
        "ledger_identity": "offline_writer(demo_evolution)" if writer else "online(demo_release/demo_app)",
        "online_surface": ["POST /api/scheduler/triggers（受控受理入队）", "POST /api/scheduler/jobs/{id}/approve（Owner 签批，乐观锁）", "POST /api/scheduler/versions/{release_id}/rollback（授权回滚，服务端实测耗时；旧路径 POST /api/scheduler/rollback 同源保留）"],
        "worker_only": ["角色节点执行与扣费", "发布阶梯 10%→100%", "预算/Checkpoint 推进", "模拟时钟推进"],
        "backstops": [
            "UNIQUE(idempotency_key)：scheduler.job / step / charge / approval 四层数据库唯一键",
            "同一事务内的 CAS 抬升 round_count/tokens_spent（重放不重复扣费）",
            "列级 UPDATE 授权：在线身份改不到 round_count/tokens_spent/lease_worker/heartbeat_at",
            "发布动作幂等键复用 Version Center 自身的重放判定（不重复发布）",
        ],
        "note": "常驻 api 容器不持有任何离线写凭据；调度写侧凭据只进一次性引导/巡检容器与 Worker 容器",
    }


__all__ = [
    "credential_boundary",
    "cross_domain_projection",
    "domain_question_counts",
    "l4_preview",
    "overview_projection",
    "viewer_permissions",
]
