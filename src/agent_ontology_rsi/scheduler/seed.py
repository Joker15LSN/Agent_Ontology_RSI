"""调度种子读取与结构自检：版本化合成资产是调度面的唯一事实源。

沿用 :mod:`agent_ontology_rsi.counterfactual.ledger` 的 ``SeedDocument`` 形状——**薄封装 +
属性访问 + 一份结构自检**：预算/事件/题库/角色契约/L4 模板/AGE 输入/跨域演示脚本都只从
``docker/seed/scheduler-v1.json`` 读，HTTP 面与 Worker 读同一份，杜绝"页面一套数、执行另一套数"。

:func:`audit_seed` 把种子与代码常量对齐（阈值、状态机、角色名、算子白名单、题库元数据），
任一处漂移就拒绝启动账本——这是 §5.6 的"锁定策略"落到工程上的位置。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from ..runtime import SCHEDULER_SEED_VERSION, Settings, load_versioned_document
from . import contracts
from .eval_assets import DOMAIN_LABELS, DOMAIN_ORDER

SEED_KEY = "scheduler_seed_version"


@dataclass(frozen=True)
class SchedulerSeed:
    """版本化调度种子的只读视图。"""

    raw: Mapping[str, Any]

    @property
    def version(self) -> str:
        return str(self.raw.get(SEED_KEY) or "")

    @property
    def authority(self) -> dict[str, Any]:
        return dict(self.raw.get("authority") or {})

    @property
    def budget(self) -> dict[str, Any]:
        return dict(self.raw.get("budget") or {})

    @property
    def checkpoint(self) -> dict[str, Any]:
        return dict(self.raw.get("checkpoint") or {})

    @property
    def events(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("event_ledger") or []]

    @property
    def domain_daily(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("domain_daily") or []]

    @property
    def question_bank(self) -> dict[str, Any]:
        return dict(self.raw.get("question_bank") or {})

    @property
    def role_contracts(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("role_contracts") or []]

    @property
    def l4_operators(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("l4_operators") or []]

    @property
    def l4_templates(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("l4_templates") or []]

    @property
    def operator_budgets(self) -> dict[str, int]:
        return {
            str(row.get("operator") or ""): int(row.get("budget_ms") or 1000)
            for row in self.l4_operators
        }

    @property
    def age(self) -> dict[str, Any]:
        return dict(self.raw.get("age_evaluation") or {})

    @property
    def release_binding(self) -> dict[str, Any]:
        return dict(self.raw.get("release_binding") or {})

    @property
    def demo(self) -> dict[str, Any]:
        return dict(self.raw.get("cross_domain_demo") or {})

    @property
    def worker(self) -> dict[str, Any]:
        return dict(self.raw.get("worker") or {})

    def event(self, event_type: str, domain: str = "") -> dict[str, Any] | None:
        wanted = str(event_type or "")
        for row in self.events:
            if str(row.get("event_type")) != wanted:
                continue
            if domain and str(row.get("domain")) != str(domain):
                continue
            return row
        return None


def before_canary(releases: list[dict[str, Any]], binding: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Derive the pre-rollout fixture from the approved D06 seed, never from live rows."""
    rows = [dict(row) for row in releases]
    by_id = {row["id"]: row for row in rows}
    baseline = by_id[binding["baseline_release_id"]]
    candidate = by_id[binding["candidate_release_id"]]
    rollout = next(item for item in candidate["seeded_decisions"] if item["action"] == "rollout:10")
    revisions = rollout["from_revisions"]
    baseline.update(weight_percent=100)
    candidate.update(status="approved", weight_percent=0, revision=revisions[candidate["id"]])
    for key in ("seeded_decisions", "decisions", "audit"):
        candidate[key] = [item for item in candidate[key] if not item["action"].endswith("rollout:10")]
    return rows


def load_scheduler_seed(settings: Settings) -> SchedulerSeed:
    document = load_versioned_document(settings.scheduler_seed_file, SEED_KEY, SCHEDULER_SEED_VERSION)
    return SchedulerSeed(document)


def audit_seed(seed: SchedulerSeed) -> list[str]:
    """结构与策略自检：种子必须与代码里的锁定策略完全一致，否则拒绝服务。"""
    problems: list[str] = []
    if seed.version != SCHEDULER_SEED_VERSION:
        problems.append(f"种子版本不符: {seed.version!r} != {SCHEDULER_SEED_VERSION!r}")
    if not seed.authority.get("external_live_data") is False:
        problems.append("authority.external_live_data 必须为 false（严禁外部实况数据）")
    if seed.authority.get("data_origin") != "synthetic-demo-only":
        problems.append("authority.data_origin 必须是 synthetic-demo-only")

    budget = seed.budget
    expected_budget = {
        "monthly_token_limit": contracts.MONTHLY_TOKEN_LIMIT,
        "warning_ratio": contracts.BUDGET_WARNING_RATIO,
        "pause_ratio": contracts.BUDGET_PAUSE_RATIO,
        "max_rounds": contracts.MAX_ROUNDS,
        "round_token_cost": contracts.ROUND_TOKEN_COST,
        "trajectory_threshold": contracts.TRAJECTORY_THRESHOLD,
        "days_threshold": contracts.DAYS_THRESHOLD,
        "accuracy_drop_pp_threshold": contracts.ACCURACY_DROP_PP_THRESHOLD,
    }
    for key, wanted in expected_budget.items():
        if key not in budget:
            problems.append(f"budget.{key} 缺失")
            continue
        if float(budget[key]) != float(wanted):
            problems.append(f"budget.{key}={budget[key]} 与代码锁定策略 {wanted} 不一致")

    states = set(contracts.JOB_STATES)
    for state in contracts.JOB_TRANSITIONS:
        if state not in states:
            problems.append(f"JOB_TRANSITIONS 含未知状态 {state}")
    for current, targets in contracts.JOB_TRANSITIONS.items():
        for target in targets:
            if target not in states:
                problems.append(f"{current} 的出边含未知状态 {target}")
    for event in seed.events:
        if str(event.get("event_type")) not in contracts.EVENT_TYPES:
            problems.append(f"事件台账含未知事件类型 {event.get('event_type')}")
        if str(event.get("domain")) not in contracts.DOMAIN_LABELS:
            problems.append(f"事件台账含未知业务域 {event.get('domain')}")
        if str(event.get("domain")) not in DOMAIN_ORDER:
            problems.append(f"事件台账业务域 {event.get('domain')} 不在四域口径内")

    daily_domains = [str(row.get("domain")) for row in seed.domain_daily]
    if sorted(daily_domains) != sorted(contracts.BUSINESS_DOMAINS):
        problems.append(f"日准确率序列未覆盖四域: {daily_domains}")
    for row in seed.domain_daily:
        label = str(row.get("label") or "")
        domain = str(row.get("domain") or "")
        if label != DOMAIN_LABELS.get(domain):
            problems.append(f"domain_daily {domain} 标签 {label} 与四域口径不一致")
        for key in ("accuracy_percent", "drop_pp", "sample_tasks"):
            if key not in row:
                problems.append(f"domain_daily {domain} 缺字段 {key}")

    roles = [str(row.get("role")) for row in seed.role_contracts]
    if roles != list(contracts.SUPERVISOR_ROLES):
        problems.append(f"角色契约清单与七角色定义不一致: {roles}")
    for row in seed.role_contracts:
        deterministic = str(row.get("role")) in contracts.DETERMINISTIC_ROLES
        if bool(row.get("llm_allowed")) == deterministic:
            problems.append(f"角色 {row.get('role')} 的 llm_allowed 与确定性角色声明冲突")
        for key in ("implementation", "inputs", "output"):
            if not str(row.get(key) or "").strip():
                problems.append(f"角色 {row.get('role')} 缺 {key}")

    operators = [str(row.get("operator")) for row in seed.l4_operators]
    if sorted(operators) != sorted(contracts.L4_OPERATORS):
        problems.append(f"L4 算子清单与白名单不一致: {operators}")
    for template in seed.l4_templates:
        node_ids = [str(node.get("id")) for node in template.get("nodes") or []]
        if len(node_ids) > contracts.L4_MAX_NODES:
            problems.append(f"模板 {template.get('id')} 节点数 {len(node_ids)} 超上限")
        if len(set(node_ids)) != len(node_ids):
            problems.append(f"模板 {template.get('id')} 节点 id 重复")
        for node in template.get("nodes") or []:
            if str(node.get("operator")) not in contracts.L4_OPERATORS:
                problems.append(f"模板 {template.get('id')} 含非白名单算子 {node.get('operator')}")
            for dep in node.get("depends_on") or []:
                if str(dep) not in node_ids:
                    problems.append(f"模板 {template.get('id')} 节点 {node.get('id')} 依赖悬空 {dep}")
        for domain in template.get("domains") or []:
            if str(domain) not in contracts.DOMAIN_LABELS:
                problems.append(f"模板 {template.get('id')} 含未知业务域 {domain}")
        if int(template.get("dag_estimated_ms") or 0) <= 0:
            problems.append(f"模板 {template.get('id')} 缺 dag_estimated_ms")

    age = seed.age
    if int(age.get("threshold_hops") or 0) != contracts.AGE_THRESHOLD_HOPS:
        problems.append(f"AGE 跳数阈值 {age.get('threshold_hops')} 与代码 {contracts.AGE_THRESHOLD_HOPS} 不一致")
    if not age.get("probe_roots"):
        problems.append("AGE 评估缺 probe_roots")
    if int((age.get("graph") or {}).get("term_nodes") or 0) <= 0:
        problems.append("AGE 评估缺图规模")

    bank = seed.question_bank
    if int(bank.get("total") or 0) < 1000:
        problems.append(f"题库规模 {bank.get('total')} 未达 1000+")
    if sorted((bank.get("per_domain") or {}).keys()) != sorted(DOMAIN_ORDER):
        problems.append("题库未按四域切分")
    isolation = bank.get("isolation") or {}
    for key in ("overlap_with_fixed_or_blind", "duplicate_prompts"):
        if key not in isolation or int(isolation[key]) != 0:
            problems.append(f"题库声明未保证 {key}=0（迭代 2 固定/盲测集零重叠、零重复）")

    demo = seed.demo
    required_domains = contracts.cross_domain_approval_required("cross_domain_roi_demo")
    if sorted(demo.get("domains") or []) != sorted(required_domains):
        problems.append(f"跨域演示域 {demo.get('domains')} 与双 Owner 要求 {required_domains} 不一致")
    if (demo.get("approval") or {}).get("required_domains") != required_domains:
        problems.append("跨域演示审批域声明与契约不一致")
    for cell in demo.get("cells") or []:
        if str(cell.get("cell")) not in ("A", "B", "C", "D"):
            problems.append(f"反事实格子标识非法: {cell.get('cell')}")
    if int((demo.get("canary") or {}).get("weight_percent") or 0) != contracts.CANARY_WEIGHT_PERCENT:
        problems.append(f"灰度权重 {demo.get('canary', {}).get('weight_percent')} 与契约 {contracts.CANARY_WEIGHT_PERCENT} 不一致")
    if int((demo.get("canary") or {}).get("observe_hours") or 0) != contracts.CANARY_OBSERVE_HOURS:
        problems.append("灰度观察时长与契约不一致")
    if int((demo.get("rollback") or {}).get("sla_seconds") or 0) <= 0:
        problems.append("回滚 SLA 缺失")
    # 对齐证据是页面 cross_domain_alignment 的契约数据源：空 regions 或自相矛盾的 ROI 明细都必须挡住。
    alignment = demo.get("alignment") or {}
    if not str(alignment.get("time_grain") or "").strip():
        problems.append("跨域演示缺 alignment.time_grain 口径串")
    if str(alignment.get("org_scope_status") or "") != "aligned":
        problems.append("跨域演示 alignment.org_scope 未声明为 aligned")
    regions = [str(item) for item in alignment.get("regions") or []]
    if len(regions) < 2 or len(set(regions)) != len(regions):
        problems.append(f"跨域演示 regions 需为 ≥2 个且不重复（当前 {regions}）")
    roi_rows = [dict(row) for row in alignment.get("region_roi") or []]
    if sorted(str(row.get("region") or "") for row in roi_rows) != sorted(regions):
        problems.append("region_roi 明细与 regions 清单不一致")
    per_capita = {
        str(row.get("region") or ""): int(row.get("revenue_per_capita_cny") or 0)
        for row in roi_rows
    }
    for row in roi_rows:
        revenue = float(row.get("revenue_million_cny") or 0.0)
        headcount = int(row.get("headcount") or 0)
        want = int(revenue * 1_000_000 / headcount) if headcount else 0
        if headcount <= 0 or abs(per_capita.get(str(row.get("region") or ""), 0) - want) > 1:
            problems.append(f"region_roi.{row.get('region')} 人均产出与营收/人数不自洽（应为 {want}）")
    flagged = [str(row.get("region") or "") for row in roi_rows if row.get("lowest_roi")]
    if len(flagged) != 1 or (per_capita and flagged[0] != min(per_capita, key=per_capita.get)):
        problems.append("region_roi 里标记的最低投入产出区必须唯一且确实是人均产出最低的那个")
    binding = seed.release_binding
    for key in ("baseline_release_id", "candidate_release_id"):
        if not str(binding.get(key) or "").strip():
            problems.append(f"release_binding.{key} 缺失")
    if binding.get("candidate_release_id") != demo.get("candidate_bundle"):
        problems.append("跨域候选必须与调度发布绑定一致")
    if binding.get("baseline_release_id") == binding.get("candidate_release_id"):
        problems.append("基线与候选发布包不能是同一个")

    worker = seed.worker
    if int(worker.get("stale_seconds") or 0) <= 0:
        problems.append("worker.stale_seconds 缺失")
    if int(worker.get("max_attempts_per_role") or 0) < 1:
        problems.append("worker.max_attempts_per_role 至少为 1")
    return problems


__all__ = ["SEED_KEY", "SchedulerSeed", "audit_seed", "load_scheduler_seed"]
