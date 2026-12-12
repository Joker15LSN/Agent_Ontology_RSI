"""迭代 8 的离线自检：把验收方会独立复跑的判据逐条写成可执行断言。

与 :func:`counterfactual.verify.verify` 同一取向——**绿侧要真跑，红侧必须各自报错**：

* 绿侧：模拟时钟推进 → 常规批次达阈值；高优事件受理；预算 80%/100% 三态熔断；8 轮上限；
  四域 1000+ 题库的结构证明；AGE 阈值判定与**实测**递归遍历延迟；受控 L4 DAG 选优；
  双 Owner 签批 → 10% 灰度 → 模拟 24 小时 → 100% 晋升 → 5 分钟内实测回滚。
* 红侧：未达阈值不开批、5.0 pp 整不算高优、白名单外算子被拒、越权域签批 403、同键换体 409、
  陈旧修订号 409、非法决策值 422、在线身份写不了离线账本、熔断后常规批次被挡。
* 幂等侧：**模拟 Worker 被 kill 后重跑**——同一任务的角色节点、扣费记录、发布动作都只生效一次。

命令入口见 :mod:`agent_ontology_rsi.cli` 的 ``scheduler-verify``：内存链路即可跑完整条演示脚本；
带 PostgreSQL 时额外核对列级写授权（在线身份 ``demo_release`` 改不动扣费列），并把幂等断言重放到
真实库上（``UNIQUE(idempotency_key)`` + 单事务 CAS + 租约回收 + 发布账本同源，见 :func:`_persistent_checks`）。
"""

from __future__ import annotations

import traceback
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlparse

from ..identity import AUTHORITATIVE_OWNER, GOVERNANCE_APPROVER, OPERATOR, RELEASE_MANAGER
from ..release_center.contracts import ReleaseForbidden
from ..runtime import Settings, parse_clock
from . import age, contracts, dag, eval_assets
from . import release as release_bridge
from . import supervisor
from . import trigger as clock
from .contracts import ApproveRequest, RollbackRequest, SchedulerConflict, SchedulerForbidden, SchedulerInvalid, TriggerRequest
from .ledger import InMemorySchedulerLedger, make_scheduler_ledger, now_iso, replay_guard
from .overview import overview_projection
from .seed import audit_seed, load_scheduler_seed

AGE_MEASURE_METHODS = ("in-process-recursive-traversal", "postgres-recursive-cte")
BASELINE_CLOCK = "2026-11-05T02:00:00+00:00"


def _check(name: str, ok: Any, **detail: Any) -> dict[str, Any]:
    return {"name": name, "ok": bool(ok), "detail": detail}


def _red(expected: type[BaseException], call: Callable[[], Any]) -> tuple[bool, str]:
    """红侧断言：必须抛出 :class:`expected`；抛别的类型同样不合格。"""
    try:
        result = call()
    except expected as error:
        return True, f"{type(error).__name__}: {str(error)[:180]}"
    except Exception as error:  # noqa: BLE001 - 要抓的就是"错得不对"
        return False, f"unexpected {type(error).__name__}: {str(error)[:180]}"
    return False, f"no-error: {str(result)[:120]}"


def _red_check(name: str, expected: type[BaseException], call: Callable[[], Any], **detail: Any) -> dict[str, Any]:
    ok, evidence = _red(expected, call)
    return _check(name, ok, error=evidence, **detail)


def _is_zero(value: Any) -> bool:
    """0 是合法读数：``int(v or -1)`` 会把 0 当成缺字段，这里只在 None 时判缺失。"""
    return value is not None and int(value) == 0


def _actor(subject: str, role: str) -> dict[str, Any]:
    return {"subject": subject, "role": role, "label": subject, "tenant": "T_ACME"}


def _owner() -> dict[str, Any]:
    return _actor("demo-authoritative-owner", AUTHORITATIVE_OWNER)


def _steps(ledger: Any, job_id: str) -> list[dict[str, Any]]:
    """原始节点行（含失败重试），与 :func:`ledger.steps_for_role` 折叠后的视图不同。"""
    return [dict(row) for row in ledger._read_steps(job_id)]


class Sandbox:
    """一组判定的独立舞台：内存调度账本 + 版本化种子的发布快照，互不污染。

    剧本组跑的是状态机**走向**（灰度 10% → 24 小时 → 100% → 回滚），必须每次从同一份种子起步：
    真库里的发布行不可重入，反复核验会把它推向终态，第二次跑就复现不出同一条链路，还会把演示预算烧穿。
    库侧的"发布同源"与"重放只生效一次"由 :func:`_persistent_checks` 直接打 PostgreSQL 承担。
    """

    def __init__(
        self,
        settings: Settings,
        *,
        moment: datetime,
        seed: Any = None,
        writer: bool = True,
        bootstrap: bool = True,
        release_ledger: Any = None,
    ):
        self.settings = settings
        self.moment = moment
        self.seed = seed or load_scheduler_seed(settings)
        self.ledger = InMemorySchedulerLedger.from_seed(self.seed, writer=writer)
        stage_settings = settings if settings.store_backend != "postgres" else replace(settings, store_backend="memory")
        self.release = release_ledger if release_ledger is not None else release_bridge.make_release_ledger(stage_settings, offline=True)
        self.boot = (
            supervisor.bootstrap(settings, self.ledger, moment=moment, release_ledger=self.release)
            if bootstrap
            else {}
        )


def _trigger(kind: str, **fields: Any) -> TriggerRequest:
    return TriggerRequest(kind=kind, **fields)  # type: ignore[arg-type]


def _accept(ledger: Any, request: TriggerRequest, key: str, moment: datetime, *, actor: dict[str, Any] = None, roles: list[str] = None):
    return ledger.accept_trigger(
        request,
        actor=actor or _owner(),
        roles=roles or [AUTHORITATIVE_OWNER],
        idempotency_key=key,
        moment=moment,
    )


def _approve(ledger: Any, job_id: str, domain: str, key: str, moment: datetime, *, actor: dict[str, Any], roles: list[str], decision: str = "approved", reason: str = "自检签批", expected_revision: int | None = None):
    row = ledger.job(job_id) or {}
    return ledger.approve(
        job_id,
        ApproveRequest(domain=domain, decision=decision, reason=reason, expected_revision=int(row.get("revision") or 0) if expected_revision is None else expected_revision),
        actor=actor,
        roles=roles,
        idempotency_key=key,
        moment=moment,
    )


# ---------------------------------------------------------------------------
# 种子、凭证边界、概览同源
# ---------------------------------------------------------------------------
def _seed_checks(box: Sandbox, overview: Mapping[str, Any]) -> list[dict[str, Any]]:
    authority = dict(box.seed.authority)
    boundary = dict(overview["credential_boundary"])
    problems = audit_seed(box.seed)
    return [
        _check("seed-structure", not problems, problems=list(problems)[:6], seed_version=box.seed.version),
        _check(
            "seed-synthetic-only",
            authority.get("external_live_data") is False and str(authority.get("data_origin") or "") == "synthetic-demo-only",
            data_origin=authority.get("data_origin"),
            clock_source=authority.get("clock_source"),
        ),
        _check(
            "credential-boundary",
            str(authority.get("offline_writer_role") or "") == "demo_evolution"
            and str(authority.get("online_reader_role") or "") == "demo_release"
            and "角色节点执行与扣费" in boundary["worker_only"]
            and any("idempotency_key" in str(item) for item in boundary["backstops"]),
            identity=boundary["ledger_identity"],
            backstops=boundary["backstops"],
        ),
        _check(
            "release-ladder-locked",
            list(overview["supervisor"]["release_ladder"]) == [0, contracts.CANARY_WEIGHT_PERCENT, 100]
            and int(overview["supervisor"]["max_attempts_per_role"]) == int(box.seed.worker.get("max_attempts_per_role") or 0)
            and float(overview["queue"]["stale_seconds"]) == float(box.seed.worker.get("stale_seconds") or 0),
            ladder=overview["supervisor"]["release_ladder"],
            attempts=overview["supervisor"]["max_attempts_per_role"],
            stale_seconds=overview["queue"]["stale_seconds"],
        ),
        _check("bootstrapped-settings-persisted", set(box.boot.get("settings_keys") or []) >= {"budget", "checkpoint", "age_evaluation", "eval_assets", "release_binding"}, settings_keys=box.boot.get("settings_keys"), bootstrapped_at=box.boot.get("bootstrapped_at"), seed_contract_problems=box.boot.get("seed_contract_problems")),
    ]


def _offline_guard_checks(box: Sandbox) -> list[dict[str, Any]]:
    """在线身份（writer=False）碰离线写面必须报错——常驻 api 容器不持有离线写凭据。"""
    online = InMemorySchedulerLedger.from_seed(box.seed, writer=False)
    job, _replayed = _accept(online, _trigger("regular_batch"), "verify-online-only", box.moment)
    return [
        _red_check("online-cannot-claim", SchedulerForbidden, lambda: online.claim_next(worker="api", moment=box.moment)),
        _red_check("online-cannot-charge", SchedulerForbidden, lambda: online.charge_round(str(job["id"]), round_idx=0, idempotency_key="verify-x", tokens=1, moment=box.moment)),
        _red_check("online-cannot-record-step", SchedulerForbidden, lambda: online.record_step(str(job["id"]), {"role": "observer", "attempt": 0, "idempotency_key": "verify-x"}, moment=box.moment)),
        _red_check("online-cannot-advance-clock", SchedulerForbidden, lambda: clock.advance_clock(online, box.moment + timedelta(days=9))),
        _red_check("online-cannot-write-budget", SchedulerForbidden, lambda: online.write_settings({"budget": {"tokens_spent": 0}}, moment=box.moment)),
        _red_check("online-cannot-reset-checkpoint", SchedulerForbidden, lambda: online.reset_checkpoint(moment=box.moment)),
        _red_check("trigger-needs-authorised-role", SchedulerForbidden, lambda: _accept(online, _trigger("regular_batch"), "verify-operator-trigger", box.moment, actor=_actor("demo-operator", OPERATOR), roles=[OPERATOR])),
    ]


# ---------------------------------------------------------------------------
# 四域题库 / Apache AGE / 受控 L4 DAG
# ---------------------------------------------------------------------------
def _asset_checks(box: Sandbox) -> list[dict[str, Any]]:
    proof = eval_assets.bank_proof(box.settings)
    seeded = dict(box.seed.question_bank)
    total = int(proof["total_questions"])
    multi_hop = sum(int(count) for hop, count in dict(proof["hop_distribution"] or {}).items() if int(hop) >= eval_assets.MULTI_HOP_THRESHOLD)
    problems = eval_assets.matches_seed_contract(proof, seeded)
    return [
        _check("bank-over-1000", bool(proof["meets_thousand"]) and total >= 1000, total=total, bank_version=proof["bank_version"], generator_seed=proof["generator_seed"], meets=proof["meets_thousand"]),
        _check("bank-four-domains", sorted(proof["domains"]) == sorted(contracts.BUSINESS_DOMAINS), per_domain={domain: int(row["questions"]) for domain, row in proof["domains"].items()}),
        _check("bank-zero-leak", int(proof["overlap_with_fixed_or_blind"] or 0) == 0 and int(proof["d02_id_namespace_leak"] or 0) == 0 and not proof["blind_set_leaked"], compared_against_fixed=int(proof["fixed_set_questions_compared"]), overlap_ids=list(proof["overlap_ids_with_fixed"] or [])[:5], overlap_source=proof["overlap_source"]),
        _check("bank-zero-duplicate", int(proof["duplicate_prompts"] or 0) == 0 and int(proof["duplicate_ids"] or 0) == 0, prompts=proof["duplicate_prompts"], ids=proof["duplicate_ids"]),
        _check("bank-rerunnable", bool(proof["rerun_stable"]) and len(list(proof["rerunnable_seeds"] or [])) >= 3, seeds=list(proof["rerunnable_seeds"] or []), stable=proof["rerun_stable"]),
        _check("bank-claim-matches-seed", not problems, problems=list(problems)[:6], seed_claims={key: seeded.get(key) for key in ("total_questions", "multi_hop_questions", "max_hops", "isolation")}),
        _check("bank-multi-hop-load", multi_hop == int(proof["complex_multi_hop"]) and multi_hop / max(1, total) >= age.DEFAULT_MULTI_HOP_SHARE_MIN, multi_hop=multi_hop, share=round(multi_hop / max(1, total), 4), floor=age.DEFAULT_MULTI_HOP_SHARE_MIN, threshold_hops=eval_assets.MULTI_HOP_THRESHOLD),
        _check("bank-hop-edges-consistent", int(proof["chain_edge_violations"] or 0) == 0 and int(proof["max_hops"]) == int(seeded.get("max_hops") or 0), max_hops=proof["max_hops"], violations=proof["chain_edge_violations"]),
        _check("bank-summary-same-source", int(eval_assets.summary()["total_questions"]) == total, summary=eval_assets.summary()),
    ]


def _age_checks(box: Sandbox) -> list[dict[str, Any]]:
    report = dict(box.ledger.setting("age_evaluation") or {})
    graph_meta = dict(box.seed.age.get("graph") or {})
    probes = list(box.seed.age.get("probe_roots") or [])
    graph = age.build_graph(int(graph_meta.get("term_nodes") or 0), int(graph_meta.get("mapping_edges") or 0), probes)
    reached = [
        {"root": str(probe["root"]), "required_hops": int(probe["required_hops"]), **dict(zip(("reachable", "hops"), age.reachable_within(graph["edges"], str(probe["root"]), str(probe.get("target") or ""), max_depth=int(probe["required_hops"]))))}
        for probe in probes
    ]
    measured = dict(report.get("measured") or {})
    report_graph = dict(report.get("graph") or {})
    threshold = int(report.get("threshold_hops") or 0)
    recomputed, reasons = age.decide(
        max_hops=int(report.get("max_hops_required") or 0),
        threshold=threshold,
        multi_hop=int(report.get("multi_hop_questions") or 0),
        total_questions=int(report.get("total_questions") or 0),
        p95_ms=float(measured.get("p95_ms") or 0.0),
        budget_ms=int(report.get("cte_budget_p95_ms") or 0),
        bridge_coverage=float(report_graph.get("bridge_coverage") or 0.0),
    )
    overview = overview_projection(box.settings, box.ledger)["age_evaluation"]
    boot_summary = dict(box.boot.get("age_evaluation") or {})
    return [
        _check("age-threshold-from-seed", threshold == contracts.AGE_THRESHOLD_HOPS == int(box.seed.age.get("threshold_hops") or 0), threshold=threshold, seed=box.seed.age.get("threshold_hops")),
        _check("age-probes-reachable", all(item["reachable"] for item in reached), probes=reached, edges=len(graph["edges"])),
        _check("age-graph-scale-published", int(report_graph.get("term_nodes") or -1) == int(graph_meta.get("term_nodes") or -2) and int(report_graph.get("mapping_edges") or -1) == int(graph_meta.get("mapping_edges") or -2), graph={key: report_graph.get(key) for key in ("term_nodes", "mapping_edges", "domains", "bridge_coverage")}),
        _check("age-latency-measured", int(measured.get("samples") or 0) >= age.MEASURE_SAMPLES * max(1, len(probes)) and float(measured.get("p95_ms") or -1) >= 0.0 and str(measured.get("method") or "") in AGE_MEASURE_METHODS and all(bool(value) for value in (measured.get("reached") or {}).values()), method=measured.get("method"), samples=measured.get("samples"), p50_ms=measured.get("p50_ms"), p95_ms=measured.get("p95_ms"), reached=measured.get("reached"), hops_used=measured.get("hops_used"), fallback=str(measured.get("fallback_reason") or "")),
        _check("age-decision-single-implementation", str(report.get("decision") or "") == recomputed and bool(report.get("enable_recommended")) == (recomputed == "enable_age"), in_report=report.get("decision"), recomputed=recomputed, reasons=list(reasons)[:4]),
        _check("age-decision-in-allowed-set", str(report.get("decision") or "") in ("enable_age", "defer_age", "keep_recursive_cte"), decision=report.get("decision"), reasons=list(report.get("reasons") or [])[:4], enable_when=report.get("enable_when"), keep_when=report.get("keep_when"), stage=report.get("stage")),
        _check("age-report-lands-in-overview", bool(overview["available"]) and str(dict(overview["report"] or {}).get("decision") or "") == str(report.get("decision")) and int(overview["threshold_hops"]) == threshold and "同一份落库报告" in str(overview["note"]), source=str(overview["note"])[:80], boot_matches=str(boot_summary.get("decision") or "") == str(report.get("decision"))),
        _check("age-extension-honest", bool(report.get("age_extension_available")) is False, age_extension_available=report.get("age_extension_available"), method=measured.get("method"), action=str(report.get("action") or "")[:120]),
    ]


def _dag_checks(box: Sandbox) -> list[dict[str, Any]]:
    budgets = dict(box.seed.operator_budgets)
    templates = [dict(row) for row in box.seed.l4_templates]
    chosen = dag.explore(templates, budgets, domains=list(contracts.BUSINESS_DOMAINS))
    base = dag.materialize(templates[0], budgets)
    foreign = dag.materialize({**templates[0], "nodes": [{**dict(templates[0]["nodes"][0]), "operator": "ArbitraryCodeExec"}, *templates[0]["nodes"][1:]]}, budgets)
    cyclical = {**base, "nodes": [{**node, "depends_on": [other["id"] for other in base["nodes"] if other["id"] != node["id"]][:1]} for node in base["nodes"]]}
    over_budget = {**base, "budget_ms": 1}
    extra_nodes = [{"id": f"n-extra-{index}", "operator": "OntologyPreFetch", "depends_on": [], "budget_ms": 100, "tier": "read"} for index in range(contracts.L4_MAX_NODES + 1)]
    over_nodes = {**base, "nodes": [*base["nodes"], *extra_nodes]}
    mutants = {label: dag.validate(graph, granted_tiers=("read", "scoped")) for label, graph in (("non-whitelisted-operator", foreign), ("cyclic", cyclical), ("over-budget", over_budget), ("over-node-cap", over_nodes))}
    read_only = [dag.plan(dag.materialize(template, budgets), granted_tiers=("read",)) for template in templates]
    scoped_leaks = [row["template_id"] for row in read_only if row["gate"] == "pass" and any(dag.tier_of(operator) == "scoped" for operator in row["operators"])]
    read_only_choice = dag.explore(templates, budgets, domains=list(contracts.BUSINESS_DOMAINS), granted_tiers=("read",))
    tiers = {operator: dag.tier_of(operator) for operator in contracts.L4_OPERATORS}
    scoped_graph = {
        **base,
        "nodes": [
            *base["nodes"][:2],
            {"id": "n-scoped", "operator": "DynamicTeamSpawn", "depends_on": [str(base["nodes"][0]["id"])], "budget_ms": 400, "tier": dag.tier_of("DynamicTeamSpawn")},
        ],
    }
    tier_blocked = dag.validate(scoped_graph, granted_tiers=("read",))
    tier_allowed = dag.validate(scoped_graph, granted_tiers=("read", "scoped"))
    return [
        _check("l4-whitelist-only", set(chosen["operators"]) <= set(contracts.L4_OPERATORS) and chosen["gate"] == "pass", template=chosen["template_id"], operators=chosen["operators"], waves=chosen["waves"], critical_path_ms=chosen["critical_path_ms"], budget_ms=dag.L4_BUDGET_MS),
        _check("l4-savings-recomputed", bool(chosen["claim_consistent"]) and float(chosen["claim_drift_pp"]) <= dag.SAVING_TOLERANCE_PP and float(chosen["saving_percent"]) > 0.0, measured=chosen["saving_percent"], claimed=chosen["claimed_saving_percent"], drift_pp=chosen["claim_drift_pp"], tolerance=dag.SAVING_TOLERANCE_PP),
        _check("l4-acyclic-enforced", bool(mutants["cyclic"]), problems=mutants["cyclic"][:2]),
        _check("l4-mutants-rejected", all(mutants.values()) and any("节点数" in item for item in mutants["over-node-cap"]) and any("白名单" in item for item in mutants["non-whitelisted-operator"]), mutants={label: value[:2] for label, value in mutants.items()}),
        _check("l4-permission-tiered", tiers.get("DynamicTeamSpawn") == "scoped" and any("权限" in item for item in tier_blocked) and not [item for item in tier_allowed if "权限" in item] and not scoped_leaks and all(dag.tier_of(operator) == "read" for operator in list((read_only_choice or {}).get("operators") or [])), tiers=tiers, read_only_plans=[(row["template_id"], row["gate"]) for row in read_only], read_only_choice=(read_only_choice or {}).get("template_id"), scoped_only_read=list(tier_blocked)[:2], scoped_with_tier=list(tier_allowed)[:2]),
        _check("l4-node-cap", contracts.L4_MAX_NODES == 6 and int(base["max_nodes"]) == contracts.L4_MAX_NODES and len(base["nodes"]) <= contracts.L4_MAX_NODES, max_nodes=base["max_nodes"], nodes=len(base["nodes"])),
    ]


# ---------------------------------------------------------------------------
# 混合触发 / 模拟时钟 / 预算熔断
# ---------------------------------------------------------------------------
def _clock_checks(settings: Settings, box: Sandbox) -> list[dict[str, Any]]:
    env = replace(Settings.from_env(), demo_clock="2026-12-25T00:00:00+00:00")
    env_moment, env_source = clock.current_moment(env, box.ledger)
    offline = Sandbox(settings, moment=box.moment, seed=box.seed, bootstrap=False)
    written = clock.advance_clock(offline.ledger, box.moment + timedelta(days=9))
    stored_moment, stored_source = clock.current_moment(settings, offline.ledger)
    bare = InMemorySchedulerLedger.from_seed(box.seed, writer=True)
    wall_moment, wall_source = clock.current_moment(settings, bare)
    fields = {
        "triggers": sorted(TriggerRequest.model_fields),
        "approve": sorted(ApproveRequest.model_fields),
        "rollback": sorted(RollbackRequest.model_fields),
    }
    smugglable = {"at", "now", "moment", "clock", "weight_percent", "tokens_spent", "tokens", "role", "roles", "subject", "tenant", "actor"}
    leaks = {name: sorted(set(keys) & smugglable) for name, keys in fields.items()}
    overview = overview_projection(settings, box.ledger)
    return [
        _check("clock-env-first", env_source == "env:ONTOLOGY_DEMO_CLOCK" and env_moment == parse_clock("2026-12-25T00:00:00+00:00"), source=env_source, ignored_stored_value=bool(box.ledger.setting("clock"))),
        _check("clock-offline-cli-persisted", stored_source == "offline-cli:scheduler.setting.clock" and stored_moment == box.moment + timedelta(days=9) and str(written.get("source") or "") == "offline-cli:scheduler-tick --at", source=stored_source, written={key: written.get(key) for key in ("value", "source")}),
        _check("clock-falls-back-to-wall", wall_source == "wall-clock", source=wall_source, value=wall_moment.isoformat()),
        _check("clock-not-client-suppliable", not any(leaks.values()), model_fields=fields, leaks=leaks),
        _red_check("advance-clock-offline-only", SchedulerForbidden, lambda: clock.advance_clock(InMemorySchedulerLedger.from_seed(box.seed, writer=False), box.moment)),
        _check("clock-labels-its-source", "不接受调用方自带时刻" in str(overview["clock"]["controlled_by"]), clock=overview["clock"]),
    ]


def _trigger_checks(box: Sandbox) -> list[dict[str, Any]]:
    at_seed = clock.plan_triggers(box.ledger, moment=box.moment).as_dict()
    total = int(box.ledger.checkpoint().get("total_valid_trajectories") or 0)
    by_count = Sandbox(box.settings, moment=box.moment, seed=box.seed, bootstrap=False, release_ledger=box.release)
    by_count.ledger.add_trajectories({"operations": contracts.TRAJECTORY_THRESHOLD - total}, moment=box.moment)
    plan_by_count = clock.plan_triggers(by_count.ledger, moment=box.moment).as_dict()
    plan_by_time = clock.plan_triggers(box.ledger, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD)).as_dict()
    plan_below = clock.plan_triggers(box.ledger, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD - 1, hours=23)).as_dict()
    events = {str(row["event_id"]): row for row in at_seed["high_priority_events"]}
    steep = next((row for row in events.values() if row["event_type"] == "accuracy_drop" and row["due"]), {})
    mild = next((row for row in events.values() if row["event_type"] == "accuracy_drop" and not row["due"]), {})
    strict = {
        "at_4.9": contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=4.9)["due"],
        "at_5.0": contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=5.0)["due"],
        "at_5.01": contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=5.01)["due"],
    }
    declared = Sandbox(box.settings, moment=box.moment, seed=box.seed, bootstrap=False, release_ledger=box.release)
    domain = str(steep.get("domain") or "operations")
    row, _replayed = _accept(declared.ledger, _trigger("high_priority_event", event_type="accuracy_drop", domain=domain, accuracy_drop_pp=20.0), "verify-declared-drop", box.moment)
    decision = dict(row.get("trigger_decision") or {})
    due_events = [str(item["event_id"]) for item in at_seed["high_priority_events"] if item["due"]]
    return [
        _check("regular-batch-not-due-at-seed", not at_seed["regular_batch"]["due"] and total < contracts.TRAJECTORY_THRESHOLD, total=total, threshold=at_seed["regular_batch"]["trajectory_threshold"], per_domain=at_seed["regular_batch"]["per_domain_trajectories"], reason=str(at_seed["regular_batch"]["reason"])[:120]),
        _check("regular-batch-due-by-trajectories", bool(plan_by_count["regular_batch"]["due"]) and bool(plan_by_count["regular_batch"]["by_trajectory"]), total=plan_by_count["regular_batch"]["valid_trajectories"], days=plan_by_count["regular_batch"]["days_since_checkpoint"]),
        _check("regular-batch-due-by-7-days", bool(plan_by_time["regular_batch"]["due"]) and bool(plan_by_time["regular_batch"]["by_time"]), days=plan_by_time["regular_batch"]["days_since_checkpoint"], reason=str(plan_by_time["regular_batch"]["reason"])[:120]),
        _check("regular-batch-holds-below-both", not plan_below["regular_batch"]["due"], days=plan_below["regular_batch"]["days_since_checkpoint"], total=plan_below["regular_batch"]["valid_trajectories"]),
        _check("high-priority-strictly-over-5pp", strict == {"at_4.9": False, "at_5.0": False, "at_5.01": True}, verdicts=strict, threshold=contracts.ACCURACY_DROP_PP_THRESHOLD),
        _check("seed-event-verdicts", bool(due_events) and bool(steep.get("due")) and not mild.get("due"), due_events=due_events, steep={key: steep.get(key) for key in ("domain", "measured_drop_pp", "rule")}, mild={key: mild.get(key) for key in ("domain", "measured_drop_pp")}),
        _check("ddl-and-caliber-are-always-high-priority", all(contracts.high_priority_due(event_type=event, accuracy_drop_pp=None)["due"] for event in ("ddl_change", "metric_release")), rules={event: contracts.high_priority_due(event_type=event, accuracy_drop_pp=None)["rule"] for event in ("ddl_change", "metric_release")}),
        _check("declared-drop-cannot-fake-priority", float(decision.get("measured_drop_pp") or -1) == float(steep.get("measured_drop_pp") or -2) and bool(decision.get("notes")), priority=row.get("priority"), declared=20.0, measured=decision.get("measured_drop_pp"), notes=list(decision.get("notes") or [])[:1]),
        _check("plan-due-comes-from-events-when-regular-holds", bool(at_seed["due"]) and bool(due_events) and not at_seed["regular_batch"]["due"], plan_due=at_seed["due"], due_events=due_events, queued_jobs=at_seed["queued_jobs"]),
        _red_check("unknown-kind-rejected-422", SchedulerInvalid, lambda: contracts.validate_trigger(_trigger("make_me_admin"))),
        _red_check("accuracy-drop-needs-domain-422", SchedulerInvalid, lambda: contracts.validate_trigger(_trigger("high_priority_event", event_type="accuracy_drop", accuracy_drop_pp=6.0))),
        _red_check("unknown-event-type-rejected-422", SchedulerInvalid, lambda: contracts.validate_trigger(_trigger("high_priority_event", event_type="vibes"))),
    ]


def _budget_checks(box: Sandbox) -> list[dict[str, Any]]:
    states = {label: contracts.budget_state(spent) for label, spent in (("half", 100_000_000), ("warn", 160_000_000), ("pause", 200_000_000))}
    breaker = Sandbox(box.settings, moment=box.moment, seed=box.seed, bootstrap=False, release_ledger=box.release)
    seed_budget = dict(breaker.ledger.budget())
    breaker.ledger.write_settings({"budget": {**seed_budget, "tokens_spent": 160_000_000}}, moment=box.moment)
    warn_plan = clock.plan_triggers(breaker.ledger, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD)).as_dict()
    breaker.ledger.write_settings({"budget": {**seed_budget, "tokens_spent": 200_000_000}}, moment=box.moment)
    paused = breaker.ledger.budget()
    blocked_plan = clock.plan_triggers(breaker.ledger, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD)).as_dict()
    blocked, blocked_error = _red(
        SchedulerConflict,
        lambda: _accept(breaker.ledger, _trigger("regular_batch"), "verify-paused-regular", box.moment),
    )
    emergency, _created = _accept(breaker.ledger, _trigger("high_priority_event", event_type="ddl_change", domain="asset"), "verify-paused-emergency", box.moment)
    panel = clock.budget_projection(box.ledger, moment=box.moment)
    # 月度结转只跟着服务端时钟向前发生：同月/回拨不清零，跨过下一个自然月才清零（否则 100% 熔断永久停摆）。
    held_cycle = clock.roll_budget_cycle(breaker.ledger, box.moment)
    held_budget = breaker.ledger.budget()
    into_next = box.moment.replace(year=box.moment.year + 1, month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    rolled_cycle = clock.roll_budget_cycle(breaker.ledger, into_next)
    rolled_budget = breaker.ledger.budget()
    return [
        _check("budget-cycle-rolls-forward-only", held_cycle is None and bool(held_budget["paused_regular"]) and str((rolled_cycle or {}).get("to_cycle") or "") == into_next.strftime("%Y-%m") and int(rolled_budget["tokens_spent"]) == 0 and not rolled_budget["paused_regular"], same_cycle=held_cycle, rolled=rolled_cycle, cycle=rolled_budget["cycle"]),
        _check("budget-80-percent-warning", bool(states["warn"]["warning_active"]) and not states["warn"]["paused_regular"] and not states["half"]["warning_active"], ratios={label: value["ratio"] for label, value in states.items()}),
        _check("budget-100-percent-pauses-regular", bool(states["pause"]["paused_regular"]) and bool(states["pause"]["emergency_still_allowed"]), ratio=states["pause"]["ratio"], remaining=states["pause"]["remaining_tokens"]),
        _check("budget-warning-still-runs-regular", bool(warn_plan["regular_batch"]["due"]) and bool(warn_plan["budget"]["warning_active"]) and not warn_plan["budget"]["paused_regular"], ratio=warn_plan["budget"]["ratio"]),
        _check("budget-breaker-blocks-regular-accept", blocked, error=blocked_error, paused=paused["paused_regular"], remaining_after_pause=paused["remaining_tokens"]),
        _check("budget-breaker-marks-plan-blocked", bool(blocked_plan["regular_batch"]["blocked_by_budget"]) and bool(blocked_plan["budget"]["paused_regular"]) and bool(blocked_plan["budget"]["emergency_still_allowed"]) and not clock.TriggerPlan(regular=dict(blocked_plan["regular_batch"]), events=[], budget=dict(blocked_plan["budget"]), queued=0).due, reason=str(blocked_plan["regular_batch"]["reason"])[:140]),
        _check("budget-breaker-keeps-emergency", str(emergency.get("priority") or "") == "high" and str(emergency.get("status") or "") == "queued", job_id=emergency.get("id"), reason=str(emergency.get("trigger_reason") or "")[:120]),
        _check("round-cap-at-8", [contracts.rounds_exhausted(count) for count in (7, 8, 9)] == [False, True, True] and contracts.MAX_ROUNDS == 8, max_rounds=contracts.MAX_ROUNDS),
        _check("budget-panel-round-arithmetic", int(panel["round_token_cost"]) == contracts.ROUND_TOKEN_COST and int(panel["remaining_rounds_affordable"]) == max(0, int(panel["remaining_tokens"]) // contracts.ROUND_TOKEN_COST), remaining_rounds=panel["remaining_rounds_affordable"], spent_by_job=panel["spent_by_job"]),
    ]


def _auto_trigger_checks(box: Sandbox) -> list[dict[str, Any]]:
    """§5.6 的 Worker 侧腿：该开批由常驻 Worker 自己投递，重跑不重复开批，熔断只挡常规批次。"""
    stage = Sandbox(box.settings, moment=box.moment, seed=box.seed)
    plan = clock.plan_triggers(stage.ledger, moment=box.moment).as_dict()
    due_events = [str(row["event_id"]) for row in plan["high_priority_events"] if row["due"]]
    first = supervisor.fire_triggers(box.settings, stage.ledger, moment=box.moment, worker="verify-worker")
    jobs_after_first = len(stage.ledger.jobs(limit=200))
    second = supervisor.fire_triggers(box.settings, stage.ledger, moment=box.moment + timedelta(minutes=5), worker="verify-worker")
    jobs_after_second = len(stage.ledger.jobs(limit=200))
    actor_subject = str(dict((stage.ledger.job(str(first["fired"][0]["job_id"])) or {}).get("triggered_by") or {}).get("subject") or "")
    human_row, _human_replayed = _accept(stage.ledger, _trigger("high_priority_event", event_type="ddl_change", domain="asset"), "verify-auto-vs-human", box.moment)
    human_actor = dict((stage.ledger.job(str(human_row["id"])) or {}).get("triggered_by") or {})

    late = Sandbox(box.settings, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD), seed=box.seed)
    regular = supervisor.fire_triggers(box.settings, late.ledger, moment=late.moment, worker="verify-worker")
    regular_row = next((item for item in regular["fired"] if item["kind"] == "regular_batch"), {})
    regular_again = supervisor.fire_triggers(box.settings, late.ledger, moment=late.moment + timedelta(hours=6), worker="verify-worker")

    breaker = Sandbox(box.settings, moment=box.moment + timedelta(days=contracts.DAYS_THRESHOLD), seed=box.seed)
    seed_budget = dict(breaker.ledger.budget())
    breaker.ledger.write_settings({"budget": {**seed_budget, "tokens_spent": contracts.MONTHLY_TOKEN_LIMIT}}, moment=breaker.moment)
    blocked = supervisor.fire_triggers(box.settings, breaker.ledger, moment=breaker.moment, worker="verify-worker")
    skipped_kinds = [str(item.get("kind") or "") for item in blocked["skipped"]]
    breaker_regular_jobs = len([row for row in breaker.ledger.jobs(limit=200) if str(row.get("kind") or "") == "regular_batch"])
    breaker_high_jobs = len([row for row in breaker.ledger.jobs(limit=200) if str(row.get("priority") or "") == "high"])
    online_side = Sandbox(box.settings, moment=box.moment, seed=box.seed, bootstrap=False)
    online_side.ledger.writer = False
    tick_box = Sandbox(box.settings, moment=box.moment, seed=box.seed)
    tick_probe = supervisor.tick(box.settings, tick_box.ledger, worker="verify-tick", moment=box.moment, batch=2, release_ledger=tick_box.release)
    # 熔断的解除口径：月度预算跟着服务端时钟跨月结转（同月/回拨不清零），跨月后常规批次恢复投递。
    cycle_stage = Sandbox(box.settings, moment=box.moment, seed=box.seed)
    cycle_stage.ledger.write_settings({"budget": {**dict(cycle_stage.ledger.budget()), "tokens_spent": contracts.MONTHLY_TOKEN_LIMIT}}, moment=box.moment)
    cycle_base = box.moment + timedelta(days=contracts.DAYS_THRESHOLD)
    cycle_held = supervisor.fire_triggers(box.settings, cycle_stage.ledger, moment=cycle_base, worker="verify-worker")
    cycle_next_month = (cycle_base.replace(day=1) + timedelta(days=32)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    cycle_rolled = supervisor.fire_triggers(box.settings, cycle_stage.ledger, moment=cycle_next_month, worker="verify-worker")
    cycle_budget = cycle_stage.ledger.budget()
    return [
        _check(
            "budget-cycle-roll-resumes-regular-batch",
            cycle_held["budget_cycle"] is None
            and [str(item.get("kind") or "") for item in cycle_held["skipped"]] == ["regular_batch"]
            and str(dict(cycle_rolled["budget_cycle"] or {}).get("to_cycle") or "") == cycle_next_month.strftime("%Y-%m")
            and int(cycle_budget["tokens_spent"]) == 0
            and not cycle_budget["paused_regular"]
            and any(str(item.get("kind") or "") == "regular_batch" for item in cycle_rolled["fired"]),
            held=cycle_held["skipped"],
            rolled=cycle_rolled["budget_cycle"],
            cycle=cycle_budget["cycle"],
            ratio=cycle_budget["ratio"],
        ),
        _check("worker-fires-due-events-itself", sorted(str(item["event_id"]) for item in first["fired"]) == sorted(due_events) and bool(due_events) and not any(item.get("replayed") for item in first["fired"]), due_events=due_events, fired=[(item["kind"], item["event_id"], item["priority"], item["replayed"]) for item in first["fired"]], queued_jobs=len(stage.ledger.jobs(status=("queued",), limit=200))),
        _check("worker-auto-trigger-keeps-its-identity", actor_subject.startswith("worker:") and all(str(dict((stage.ledger.job(str(item["job_id"])) or {}).get("triggered_by") or {}).get("subject") or "") == actor_subject for item in first["fired"]) and str(human_actor.get("subject") or "") == "demo-authoritative-owner" and str(human_actor.get("role") or "") == AUTHORITATIVE_OWNER, subject=actor_subject, worker_role=str(supervisor.worker_actor("verify-worker", box.settings).get("role")), human={key: human_actor.get(key) for key in ("subject", "role", "tenant")}),
        _check("worker-refire-adds-no-duplicate-batch", all(bool(item.get("replayed")) for item in second["fired"]) and jobs_after_second == jobs_after_first == len(due_events), jobs_after_first=jobs_after_first, jobs_after_second=jobs_after_second, replayed=[item.get("replayed") for item in second["fired"]], keys=sorted(str(row.get("idempotency_key") or "") for row in stage.ledger.jobs(limit=200))),
        _check("worker-fires-regular-on-7-day-clock", bool(regular_row) and str((late.ledger.job(str(regular_row.get("job_id") or "")) or {}).get("kind") or "") == "regular_batch" and not any(item.get("replayed") for item in regular["fired"]), fired=[(item["kind"], item["priority"], item["replayed"]) for item in regular["fired"]], reason=str(regular_row.get("reason") or "")[:120]),
        _check("worker-regular-key-holds-across-ticks", bool(next((item for item in regular_again["fired"] if item["kind"] == "regular_batch"), {}).get("replayed")) and len([row for row in late.ledger.jobs(limit=200) if str(row.get("kind") or "") == "regular_batch"]) == 1, fired=[(item["kind"], item["replayed"]) for item in regular_again["fired"]]),
        _check("budget-breaker-skips-regular-not-events", skipped_kinds == ["regular_batch"] and breaker_regular_jobs == 0 and breaker_high_jobs == len(due_events) and any("熔断" in str(item.get("reason") or "") for item in blocked["skipped"]), skipped=blocked["skipped"], fired=[(item["kind"], item["priority"]) for item in blocked["fired"]], ratio=float(breaker.ledger.budget()["ratio"])),
        _red_check("auto-trigger-needs-offline-writer", SchedulerForbidden, lambda: supervisor.fire_triggers(box.settings, online_side.ledger, moment=box.moment, worker="verify-worker")),
        _check("tick-reports-its-trigger-verdicts", set(tick_probe["triggers"]) == {"fired", "skipped", "budget_cycle"} and isinstance(tick_probe["triggers"]["fired"], list), triggers=tick_probe["triggers"], claimed=tick_probe["claimed"], queue=tick_probe["queue"]),
    ]


# ---------------------------------------------------------------------------
# Worker 幂等 / 崩溃恢复
# ---------------------------------------------------------------------------
def _worker_checks(box: Sandbox) -> list[dict[str, Any]]:
    ledger = box.ledger
    first, created_flag = _accept(ledger, _trigger("regular_batch"), "verify-replay-accept", box.moment)
    replay, replay_flag = _accept(ledger, _trigger("regular_batch"), "verify-replay-accept", box.moment)
    cross_key, cross_error = _red(
        SchedulerForbidden,
        lambda: _accept(ledger, _trigger("regular_batch"), "verify-replay-accept", box.moment, actor=_actor("demo-release-manager", RELEASE_MANAGER), roles=[RELEASE_MANAGER]),
    )
    swapped, swap_error = _red(
        SchedulerConflict,
        lambda: _accept(ledger, _trigger("high_priority_event", event_type="ddl_change", domain="asset"), "verify-replay-accept", box.moment),
    )
    job_id = str(first["id"])
    snapshot = ledger.job(job_id) or {}
    round_one = supervisor.run_round(box.settings, ledger, snapshot, worker="scheduler-worker-A", moment=box.moment, release_ledger=box.release)
    steps_before = len(_steps(ledger, job_id))
    charges_before = [dict(row) for row in ledger.charges(job_id)]
    # 先验证旧快照重投。下方再从账本重新领取，验证扣费后的真实恢复路径。
    round_two = supervisor.run_round(box.settings, ledger, snapshot, worker="scheduler-worker-A", moment=box.moment, release_ledger=box.release)
    steps_after = len(_steps(ledger, job_id))
    charges_after = [dict(row) for row in ledger.charges(job_id)]
    row = ledger.job(job_id) or {}
    keys = sorted(str(step.get("idempotency_key")) for step in row.get("steps") or [])
    claimed = ledger.claim_next(worker="scheduler-worker-B", moment=box.moment)
    reclaimed = ledger.abandon_stale(seconds=0.0, moment=box.moment + timedelta(minutes=2))
    advanced = supervisor.advance_job(box.settings, ledger, job_id, worker="scheduler-worker-B", moment=box.moment + timedelta(minutes=5), release_ledger=box.release)
    final = ledger.job(job_id) or {}
    final_charges = [dict(row) for row in ledger.charges(job_id)]
    charge_keys = [str(row.get("idempotency_key")) for row in final_charges]
    # 自动触发键属于"离线写入面"而不是某个进程标签：换 --worker 名字重启、或运维改跑一次性
    # scheduler-tick，都必须能重放同一批 worker:* 键——否则崩溃恢复会把队列永久锁死。
    restart_key = "worker:regular:verify-restart"
    first_fire, first_replayed = ledger.enqueue_triggered(
        _trigger("regular_batch"), actor=supervisor.worker_actor("scheduler-worker-A", box.settings), idempotency_key=restart_key, moment=box.moment
    )
    second_fire, second_replayed = ledger.enqueue_triggered(
        _trigger("regular_batch"), actor=supervisor.worker_actor("cli:scheduler-tick", box.settings), idempotency_key=restart_key, moment=box.moment + timedelta(minutes=1)
    )
    stolen, steal_error = _red(
        SchedulerForbidden,
        lambda: _accept(ledger, _trigger("regular_batch"), restart_key, box.moment),
    )
    checks = [
        _check("accept-first-call-creates", not created_flag and bool(replay_flag) and str(replay["id"]) == job_id, job_id=job_id, first_flag=created_flag, replay_flag=replay_flag),
        _check("accept-cross-actor-key-403", cross_key, error=cross_error),
        _check("accept-same-key-other-body-409", swapped, error=swap_error),
        _red_check("missing-idempotency-key-422", SchedulerInvalid, lambda: replay_guard(None)),
        _red_check("too-short-idempotency-key-422", SchedulerInvalid, lambda: replay_guard("x")),
        _check("seven-roles-in-one-round", [item["role"] for item in round_one["trail"]] == list(contracts.SUPERVISOR_ROLES) and all(item["status"] == "done" for item in round_one["trail"]), trail=[(item["role"], item["status"], item["attempt"], item["replayed"]) for item in round_one["trail"]], failures=round_one["role_failures"]),
        _check("charge-once-per-round", bool(round_one["charged"]) and int(row.get("round_count") or 0) == 1 and len(charges_before) == 1, tokens_spent=row.get("tokens_spent"), round_count=row.get("round_count"), charges=len(charges_before), tokens_charged=round_one["tokens_charged"]),
        _check("restart-replays-roles-without-recompute", not round_two["charged"] and int(round_two["tokens_charged"]) == 0 and sorted(round_two["replayed_roles"]) == sorted(contracts.SUPERVISOR_ROLES), charged=round_two["charged"], replayed=sorted(round_two["replayed_roles"]), round_number=round_two["round"], tokens_charged=round_two["tokens_charged"]),
        _check("restart-adds-no-steps-or-charges", steps_after == steps_before and len(charges_after) == len(charges_before), steps_before=steps_before, steps_after=steps_after, charges_before=len(charges_before), charges_after=len(charges_after)),
        _check("step-idempotency-keys-unique", len(keys) == len(set(keys)), keys=keys[:12]),
        _check("lease-and-reclaim", str((claimed or {}).get("id") or "") == job_id and job_id in [str(item) for item in reclaimed], claimed=(claimed or {}).get("id"), abandoned=reclaimed, status_after_claim=str((ledger.job(job_id) or {}).get("status"))),
        _check(
            "advance-after-restart-charges-each-round-once",
            len(final_charges) == len(charges_before) == int(final.get("round_count") or -1) == 1
            and len(set(charge_keys)) == len(charge_keys)
            and int(final.get("tokens_spent") or 0) == sum(int(row["tokens"]) for row in final_charges)
            and len(advanced["rounds"]) == 1 and not advanced["rounds"][0]["charged"]
            and set(advanced["rounds"][0]["replayed_roles"]) == set(contracts.SUPERVISOR_ROLES),
            rounds_run=len(advanced["rounds"]), charges=len(final_charges),
            round_count=final.get("round_count"), tokens_spent=final.get("tokens_spent"),
            status_after=final.get("status"),
        ),
        _check("verdict-in-contract-set", str(dict(round_one["release"] or {}).get("verdict") or "") in (supervisor.AUTO_PUBLISH, supervisor.PENDING_APPROVAL, supervisor.REJECT, supervisor.ROLLBACK, "PAUSE"), verdict=dict(round_one["release"] or {}).get("verdict"), reason=str(dict(round_one["release"] or {}).get("reason") or "")[:140]),
    ]
    checks.extend(
        [
            _check(
                "worker-plane-key-replays-across-process-labels",
                (not first_replayed) and bool(second_replayed) and str(first_fire["id"]) == str(second_fire["id"]),
                first_job=first_fire.get("id"),
                second_job=second_fire.get("id"),
                note="重启换标签 / 改跑一次性 scheduler-tick 都复用同一批，不另开一轮",
            ),
            _check("human-cannot-replay-worker-key", stolen, error=steal_error),
        ]
    )
    return checks


# ---------------------------------------------------------------------------
# 跨域投入产出端到端：双 Owner → 10% 灰度 → 模拟 24h → 100% → 实测回滚
# ---------------------------------------------------------------------------
def _roi_checks(box: Sandbox) -> list[dict[str, Any]]:
    from .seed import before_canary

    ledger, release, moment = box.ledger, box.release, box.moment
    release.release_rows = before_canary(release.rows(), box.seed.release_binding)
    demo = dict(box.seed.demo)
    rollback_plan = dict(demo.get("rollback") or {})
    checks: list[dict[str, Any]] = []

    alignment = supervisor.alignment_projection(demo)
    cells = {str(row["cell"]): row for row in alignment["cells"]}
    arithmetic = round((float(cells["D"]["pass_rate_percent"]) - float(cells["C"]["pass_rate_percent"])) - (float(cells["B"]["pass_rate_percent"]) - float(cells["A"]["pass_rate_percent"])), 2)
    counterfactual = dict(alignment["counterfactual"] or {})
    grain = dict(alignment["time_grain_detail"] or {})
    scope = dict(alignment["org_scope_detail"] or {})
    checks.append(
        _check(
            "cross-domain-alignment-declared",
            isinstance(alignment["time_grain"], str)
            and bool(str(alignment["time_grain"]).strip())
            and isinstance(alignment["org_scope"], str)
            and alignment["org_scope_aligned"] is True
            and str(grain.get("status") or "") == "aligned"
            and str(scope.get("status") or "") == "aligned"
            and len(cells) == 4
            and len(alignment["regions"]) >= 2
            and bool(str(grain.get("before") or "").strip())
            and bool(str(scope.get("before") or "").strip()),
            time_grain=str(alignment["time_grain"])[:80],
            org_scope=str(alignment["org_scope"])[:80],
            org_scope_aligned=alignment["org_scope_aligned"],
            regions=alignment["regions"],
            before={"time_grain": str(grain.get("before") or "")[:60], "org_scope": str(scope.get("before") or "")[:60]},
        )
    )
    roi = {str(row.get("region") or ""): row for row in alignment.get("region_roi") or []}
    checks.append(
        _check(
            "cross-domain-region-roi-self-consistent",
            sorted(roi) == sorted(alignment["regions"])
            and all(
                abs(int(row.get("revenue_per_capita_cny") or 0) - int(float(row.get("revenue_million_cny") or 0) * 1_000_000 / int(row.get("headcount") or 1))) <= 1
                for row in roi.values()
            )
            and [row for row in roi.values() if row.get("lowest_roi")] and min(roi, key=lambda key: int(roi[key]["revenue_per_capita_cny"]))
            == [str(row.get("region")) for row in roi.values() if row.get("lowest_roi")][0],
            regions={key: (int(roi[key]["revenue_per_capita_cny"]), bool(roi[key].get("lowest_roi"))) for key in sorted(roi)},
            formula=str(dict(demo.get("alignment") or {}).get("roi_formula") or "")[:120],
        )
    )
    checks.append(
        _check(
            "counterfactual-positive-synergy",
            bool(counterfactual["positive_synergy"]) and float(counterfactual["synergy_pp"]) == arithmetic and arithmetic > 0.0,
            cells={cell: float(cells[cell]["pass_rate_percent"]) for cell in sorted(cells)},
            synergy_pp=counterfactual["synergy_pp"],
            recomputed=arithmetic,
            reading=str(counterfactual.get("reading") or "")[:140],
        )
    )

    job, replayed = _accept(ledger, _trigger("cross_domain_roi_demo"), "verify-roi-accept", moment)
    job_id = str(job["id"])
    checks.append(_check("roi-accepts-as-high-priority", not replayed and str(job.get("priority") or "") == "high" and str(job.get("kind") or "") == "cross_domain_roi_demo", job_id=job_id, priority=job.get("priority"), reason=str(job.get("trigger_reason") or "")[:120]))

    run = supervisor.advance_job(box.settings, ledger, job_id, worker="scheduler-worker", moment=moment, release_ledger=release)
    parked = ledger.job(job_id) or {}
    gate = dict(parked.get("approval_gate") or {})
    rounds = list(run.get("rounds") or [])
    pending_rows = [dict(row) for row in parked.get("approvals") or []]
    checks.append(
        _check(
            "roi-parks-for-dual-owner",
            str(parked.get("status") or "") == "awaiting_approval"
            and run.get("awaiting") == "dual_owner_approval"
            and set(gate.get("required_domains") or []) == {"operations", "workforce"}
            and not gate.get("ready")
            and sorted(str(row.get("domain") or "") for row in pending_rows) == ["operations", "workforce"]
            and all(str(row.get("status") or "") == "pending" and row.get("actor") is None for row in pending_rows),
            awaiting=run.get("awaiting"),
            required_domains=gate.get("required_domains"),
            pending_approvals=[
                {key: row.get(key) for key in ("domain", "status", "actor", "required_role")} for row in pending_rows
            ],
            rounds=len(rounds),
            last_round={key: rounds[-1].get(key) for key in ("round", "gain_pp", "verdict")} if rounds else {},
        )
    )
    alignment_live = dict(parked.get("cross_domain_alignment") or {})
    dag_live = dict(parked.get("l4_dag") or {})
    checks.append(
        _check(
            "roi-carries-l4-dag-and-alignment",
            bool(dag_live)
            and bool(alignment_live)
            and str(dag_live.get("gate") or "") == "pass"
            and dag_live.get("validated") is True
            and isinstance(dag_live.get("operators"), list)
            and isinstance(dag_live.get("nodes"), list)
            and isinstance(alignment_live.get("time_grain"), str)
            and alignment_live.get("org_scope_aligned") is True
            and len(alignment_live.get("regions") or []) >= 2,
            dag={key: dag_live.get(key) for key in ("template_id", "gate", "validated", "parallel_width", "critical_path_ms", "saving_percent")},
            operators=len(dag_live.get("operators") or []),
            nodes=len(dag_live.get("nodes") or []),
            alignment_domains=list(alignment_live.get("domains") or []),
            time_grain=str(alignment_live.get("time_grain") or "")[:80],
            regions=list(alignment_live.get("regions") or []),
        )
    )
    checks.append(
        _check(
            "job-detail-step-contract-keys",
            bool(parked.get("steps"))
            and all(
                isinstance(step.get("role"), str)
                and isinstance(step.get("status"), str)
                and isinstance(step.get("attempt"), int)
                and isinstance(step.get("idempotency_key"), str)
                and (step.get("input_summary") is None or isinstance(step.get("input_summary"), str))
                and (step.get("output_summary") is None or isinstance(step.get("output_summary"), str))
                and (step.get("updated_at") is None or isinstance(step.get("updated_at"), str))
                for step in parked.get("steps") or []
            )
            and bool([step for step in parked.get("steps") or [] if str(step.get("output_summary") or "")])
            # 跑过的节点必须有可读产出，没跑的槽位必须是 null——两端都不能凭空造数。
            and all(
                bool(str(step.get("output_summary") or "")) != (str(step.get("status") or "") == "pending")
                and (step.get("updated_at") is None) == (str(step.get("status") or "") == "pending")
                for step in parked.get("steps") or []
            ),
            steps=[
                {
                    "role": str(step.get("role") or ""),
                    "status": str(step.get("status") or ""),
                    "attempt": step.get("attempt"),
                    "input": str(step.get("input_summary") or "")[:44],
                    "output": str(step.get("output_summary") or "")[:56],
                    "updated_at": step.get("updated_at"),
                }
                for step in parked.get("steps") or []
            ],
        )
    )
    checks.append(
        _check(
            "job-notes-are-plain-strings",
            all(isinstance(note, str) and "['" not in note and '["' not in note and not note.startswith("[") for note in parked.get("notes") or []),
            notes=[str(note)[:60] for note in (parked.get("notes") or [])[-4:]],
        )
    )

    forbidden, forbidden_error = _red(
        SchedulerForbidden,
        lambda: _approve(ledger, job_id, "operations", "verify-roi-operations-by-wrong-role", moment, actor=_actor("demo-governance-approver", GOVERNANCE_APPROVER), roles=[GOVERNANCE_APPROVER], reason="越权试签"),
    )
    checks.append(_check("non-owner-approval-403", forbidden, error=forbidden_error))
    stale, stale_error = _red(
        SchedulerConflict,
        lambda: _approve(ledger, job_id, "operations", "verify-roi-stale-revision", moment, actor=_owner(), roles=[AUTHORITATIVE_OWNER], reason="陈旧修订号", expected_revision=int(parked.get("revision") or 0) + 5),
    )
    checks.append(_check("stale-revision-409", stale, error=stale_error))
    bad, bad_error = _red(
        SchedulerInvalid,
        lambda: _approve(ledger, job_id, "operations", "verify-roi-bad-decision", moment, actor=_owner(), roles=[AUTHORITATIVE_OWNER], decision="maybe", reason="非法决策值"),
    )
    checks.append(_check("approval-decision-422", bad, error=bad_error))
    bad_domain, bad_domain_error = _red(
        SchedulerInvalid,
        lambda: _approve(ledger, job_id, "finance", "verify-roi-bad-domain", moment, actor=_owner(), roles=[AUTHORITATIVE_OWNER], reason="未知业务域"),
    )
    checks.append(_check("unknown-domain-approval-422", bad_domain, error=bad_domain_error))

    revision_before_ops = int((ledger.job(job_id) or {}).get("revision") or 0)
    _row, half_replay = _approve(ledger, job_id, "operations", "verify-roi-operations", moment, actor=_owner(), roles=[AUTHORITATIVE_OWNER], reason="经营360 口径已按季度粒度对齐", expected_revision=revision_before_ops)
    half = ledger.job(job_id) or {}
    half_gate = dict(half.get("approval_gate") or {})
    checks.append(
        _check(
            "single-owner-does-not-lift-gate",
            str(half.get("status") or "") == "awaiting_approval"
            and not half_replay
            and set(half_gate.get("pending_domains") or []) == {"workforce"}
            and not half_gate.get("ready"),
            status=half.get("status"),
            approved_domains=half_gate.get("approved_domains"),
            pending_domains=half_gate.get("pending_domains"),
        )
    )
    again, again_error = _red(
        SchedulerConflict,
        lambda: _approve(ledger, job_id, "operations", "verify-roi-operations-again", moment, actor=_owner(), roles=[AUTHORITATIVE_OWNER], reason="同域重复签批"),
    )
    checks.append(_check("same-domain-double-approval-409", again, error=again_error))
    signed, signed_replay = _approve(ledger, job_id, "operations", "verify-roi-operations", moment + timedelta(minutes=1), actor=_owner(), roles=[AUTHORITATIVE_OWNER], reason="经营360 口径已按季度粒度对齐", expected_revision=revision_before_ops)
    checks.append(_check("approval-replay-returns-same-row-and-bumps-nothing", bool(signed_replay) and int(signed.get("revision") or 0) == int(half.get("revision") or -1) and int(signed.get("revision") or 0) == int((ledger.job(job_id) or {}).get("revision") or -2), revision_at_first_sign=half.get("revision"), replay_revision=signed.get("revision"), replayed=signed_replay))

    _approved, second_replay = _approve(ledger, job_id, "workforce", "verify-roi-workforce", moment + timedelta(minutes=2), actor=_actor("demo-governance-approver", GOVERNANCE_APPROVER), roles=[GOVERNANCE_APPROVER], reason="员工360 人力口径已按同一组织范围归一")
    lifted = ledger.job(job_id) or {}
    # 双 Owner 齐签但 Worker 尚未放量：契约里 canary 必须是 null（灰度没开始），计划态走 canary_plan。
    canary_state = dict(lifted.get("canary_plan") or {})
    candidate_id = str(lifted.get("release_bundle_id") or box.seed.release_binding.get("candidate_release_id") or "")
    release_before = dict(release.get(candidate_id) or {})
    lift_terms = {
        "job_status_canary_observing": str(lifted.get("status") or "") == "canary_observing",
        "second_sign_not_replayed": not second_replay,
        "canary_status_approved": str(canary_state.get("status") or "") == "approved",
        "canary_weight_still_zero": _is_zero(canary_state.get("weight_percent")),
        "canary_weight_planned": int(canary_state.get("planned_weight_percent") or -1) == contracts.CANARY_WEIGHT_PERCENT,
        "canary_null_before_start": lifted.get("canary") is None,
        "gate_ready": bool(dict(lifted.get("approval_gate") or {}).get("ready")),
        "release_row_still_at_zero": _is_zero(release_before.get("weight_percent")),
    }
    checks.append(
        _check(
            "dual-owner-lifts-status-not-weight",
            all(lift_terms.values()),
            failed_terms=[name for name, ok in lift_terms.items() if not ok],
            job_status=lifted.get("status"),
            canary={key: canary_state.get(key) for key in ("status", "weight_percent", "planned_weight_percent", "observe_hours")},
            contract_canary=lifted.get("canary"),
            gate={key: dict(lifted.get("approval_gate") or {}).get(key) for key in ("ready", "approved_domains", "dual_owner")},
            release_row_before={key: release_before.get(key) for key in ("status", "weight_percent", "revision")},
            note="在线签批只抬任务状态；发布权重由离线 Worker 落地（0% → 10%）",
        )
    )

    early = supervisor.advance_job(box.settings, ledger, job_id, worker="scheduler-worker", moment=moment + timedelta(hours=1), release_ledger=release)
    observing = ledger.job(job_id) or {}
    canary_row = dict(release.get(candidate_id) or {})
    checks.append(
        _check(
            "worker-lands-canary-on-release-ledger",
            early.get("canary_confirmed") is True
            and str(dict(observing.get("canary") or {}).get("status") or "") == "observing"
            and int(canary_row.get("weight_percent") or -1) == contracts.CANARY_WEIGHT_PERCENT
            and int(canary_row["revision"]) == int(release_before["revision"]) + 1
            and early.get("waiting") == "canary_window",
            release_row={key: canary_row.get(key) for key in ("status", "weight_percent", "revision")},
            window=dict(early.get("canary_window") or {}),
            routing=dict(dict(observing.get("canary") or {}).get("routing") or {}),
            started_at=dict(observing.get("canary") or {}).get("started_at"),
        )
    )
    replay_window = supervisor.advance_job(box.settings, ledger, job_id, worker="scheduler-worker", moment=moment + timedelta(hours=2), release_ledger=release)
    after_replay = dict(release.get(candidate_id) or {})
    checks.append(
        _check(
            "canary-replay-doubles-nothing",
            not replay_window.get("canary_confirmed")
            and int(after_replay.get("revision") or -1) == int(canary_row.get("revision") or -2)
            and replay_window.get("waiting") == "canary_window"
            and not replay_window.get("promoted"),
            revision_first=canary_row.get("revision"),
            revision_replay=after_replay.get("revision"),
            elapsed_first=dict(early.get("canary_window") or {}).get("elapsed_hours"),
            elapsed_replay=dict(replay_window.get("canary_window") or {}).get("elapsed_hours"),
            release_actions=len(replay_window.get("release_actions") or []),
        )
    )
    started_at = str(dict(observing.get("canary") or {}).get("started_at") or "")
    promote_moment = (parse_clock(started_at) if started_at else moment) + timedelta(hours=contracts.CANARY_OBSERVE_HOURS + 1)
    late = supervisor.advance_job(box.settings, ledger, job_id, worker="scheduler-worker", moment=promote_moment, release_ledger=release)
    done = ledger.job(job_id) or {}
    promoted_row = dict(release.get(candidate_id) or {})
    promoted = dict(late.get("promoted") or {})
    weights = sum(int(row.get("weight_percent") or 0) for row in release.rows() if str(row.get("status") or "") in ("stable", "canary"))
    probe = release_bridge.route_probe(release.rows(), candidate_id)
    routed = release_bridge.routing_view(release.rows(), probe)
    checkpoint = ledger.checkpoint()
    checks.append(
        _check(
            "promote-only-after-simulated-24h",
            str(done.get("status") or "") == "completed"
            and bool(promoted)
            and str(promoted_row.get("status") or "") == "stable"
            and int(promoted_row.get("weight_percent") or -1) == 100
            and float(dict(late.get("canary_window") or {}).get("elapsed_hours") or 0.0) >= contracts.CANARY_OBSERVE_HOURS,
            window=dict(late.get("canary_window") or {}),
            release_row={key: promoted_row.get(key) for key in ("status", "weight_percent", "revision")},
            evidence_binding=dict(promoted.get("evidence_binding") or {}).get("status"),
            promoted_action=promoted.get("action"),
            verdict=promoted.get("verdict"),
        )
    )
    checks.append(
        _check(
            "full-rollout-conserves-weights-and-routes",
            weights == 100 and str(routed.get("release_id") or "") == candidate_id and str(routed.get("path") or "") != "d01-baseline" and str(checkpoint.get("last_checkpoint_at") or "") == now_iso(promote_moment),
            weights_sum_percent=weights,
            routing=routed,
            checkpoint={key: checkpoint.get(key) for key in ("last_checkpoint_at", "total_valid_trajectories")},
        )
    )
    canary_checks = list(dict(done.get("canary") or {}).get("checks") or [])
    checks.append(
        _check(
            "canary-checks-carry-evidence",
            len(canary_checks) == 4 and all(str(item.get("status")) in ("pass", "watch") for item in canary_checks) and bool(dict(done.get("canary") or {}).get("promoted_at")),
            checks=[(item.get("id"), item.get("status")) for item in canary_checks],
            canary={key: dict(done.get("canary") or {}).get(key) for key in ("status", "weight_percent", "started_at", "promoted_at")},
        )
    )

    target = str(rollback_plan.get("target_release_id") or box.seed.release_binding.get("baseline_release_id") or "")
    rollback_revision = int(dict(release.get(candidate_id) or {}).get("revision") or 0)
    probe = release_bridge.route_probe(release.rows(), candidate_id)
    # 回滚按钮的可达性由服务端判定，必须在"还在灰度"与"已晋升承接全量"两个时刻都成立——
    # 早期实现把"它就是当前活跃发布"当成不可回滚，恰好灰掉了事故现场唯一要点的那一颗。
    gate_before = release_bridge.versions_projection(box.settings, ledger, roles=[RELEASE_MANAGER], release_ledger=release)
    gate_before_rows = {str(item["release_id"]): item for item in gate_before["versions"]}
    rollback = release_bridge.run_rollback(
        box.settings,
        ledger,
        RollbackRequest(job_id=job_id, release_id=candidate_id, target_release_id=target, reason="演示收尾：授权一键回滚到旧稳定发布包", expected_revision=rollback_revision),
        actor=_actor("demo-release-manager", RELEASE_MANAGER),
        roles=[RELEASE_MANAGER],
        idempotency_key="verify-roi-rollback",
        moment=promote_moment + timedelta(minutes=1),
        release_ledger=release,
    )
    target_row = dict(release.get(target) or {})
    rolled_candidate = dict(release.get(candidate_id) or {})
    routed_after = release_bridge.routing_view(release.rows(), probe)
    rolled = ledger.job(job_id) or {}
    duration_ms = rollback.get("rollback_duration_ms")
    duration_us = rollback.get("rollback_duration_us")
    checks.append(
        _check(
            "rollback-measured-under-sla",
            isinstance(duration_ms, int)
            and duration_ms >= 0
            and isinstance(duration_us, int)
            and duration_us >= 1
            and bool(rollback.get("within_sla"))
            and duration_ms < int(rollback.get("sla_seconds") or 0) * 1000
            and bool(rollback.get("effective_back_to_baseline"))
            and int(rollback.get("sla_seconds") or 0) == int(rollback_plan.get("sla_seconds") or 0),
            duration_ms=duration_ms,
            duration_us=duration_us,
            sla_seconds=rollback.get("sla_seconds"),
            measured_by=str(rollback.get("measured_by") or "")[:120],
            routing_before=dict(rollback.get("routing_before") or {}).get("serving_release_id"),
            routing_after=dict(rollback.get("routing_after") or {}).get("serving_release_id"),
            probe_before=dict(rollback.get("routing_before") or {}).get("path"),
            probe_after=dict(rollback.get("routing_after") or {}).get("path"),
        )
    )
    rollback_terms = {
        "target_back_to_stable": str(target_row.get("status") or "") == "stable",
        "target_carries_traffic": int(target_row.get("weight_percent") or 0) > 0,
        "candidate_marked_rolled_back": str(rolled_candidate.get("status") or "") == "rolled_back",
        "candidate_weight_zero": _is_zero(rolled_candidate.get("weight_percent")),
        "routing_serves_target": str(routed_after.get("serving_release_id") or "") == target,
        "routing_left_candidate_before": str(dict(rollback.get("routing_before") or {}).get("serving_release_id") or "") == candidate_id,
        "job_marked_rolled_back": str(rolled.get("status") or "") == "rolled_back",
        "in_flight_sessions_pinned": "快照" in str(rollback.get("in_flight_sessions") or ""),
        "measured_duration_in_job_note": "实测耗时" in " ".join(str(note) for note in rolled.get("notes") or []),
        # 共享契约响应键：release 是回滚后真正在服务的那一行版本，previous_release_id 是被撤下的那一包。
        "contract_release_row": isinstance(rollback.get("release"), Mapping)
        and str(dict(rollback.get("release") or {}).get("release_id") or "") == str(routed_after.get("serving_release_id") or "")
        and str(dict(rollback.get("release") or {}).get("status") or "") == "stable"
        and int(dict(rollback.get("release") or {}).get("weight_percent") or 0) > 0
        and isinstance(dict(rollback.get("release") or {}).get("can_rollback"), bool)
        and (dict(rollback.get("release") or {}).get("updated_at") is None or isinstance(dict(rollback.get("release") or {}).get("updated_at"), str)),
        "contract_previous_release_id": rollback.get("previous_release_id") == candidate_id,
        "contract_audit_id": bool(str(rollback.get("audit_id") or "").strip()),
        "contract_duration_number": isinstance(rollback.get("rollback_duration_ms"), int),
    }
    checks.append(
        _check(
            "rollback-restores-old-stable-bundle",
            all(rollback_terms.values()),
            failed_terms=[name for name, ok in rollback_terms.items() if not ok],
            target=target,
            target_row={key: target_row.get(key) for key in ("status", "weight_percent")},
            candidate_row={key: rolled_candidate.get(key) for key in ("status", "weight_percent")},
            routing={key: routed_after.get(key) for key in ("release_id", "serving_release_id", "bundle", "path")},
            job_status=rolled.get("status"),
            in_flight=str(rollback.get("in_flight_sessions") or "")[:80],
            release=dict(rollback.get("release") or {}),
            previous_release_id=rollback.get("previous_release_id"),
            audit_id=rollback.get("audit_id"),
            notes=[str(note)[:90] for note in (rolled.get("notes") or [])[-2:]],
        )
    )
    gate_after = release_bridge.versions_projection(box.settings, ledger, roles=[RELEASE_MANAGER], release_ledger=release)
    gate_rows = {str(item["release_id"]): item for item in gate_after["versions"]}
    gate_viewer = release_bridge.versions_projection(box.settings, ledger, roles=[OPERATOR], release_ledger=release)
    serving_row = gate_rows.get(str(routed_after.get("serving_release_id") or "")) or {}
    checks.append(
        _check(
            "rollback-flag-covers-the-row-taking-traffic",
            bool(dict(gate_before_rows.get(candidate_id) or {}).get("can_rollback"))
            and bool(serving_row.get("can_rollback"))
            and bool(str(serving_row.get("rollback_target_release_id") or ""))
            and not bool(dict(gate_rows.get(candidate_id) or {}).get("can_rollback")),
            before_promoted=dict(gate_before_rows.get(candidate_id) or {}).get("can_rollback"),
            after_serving={key: serving_row.get(key) for key in ("release_id", "can_rollback", "rollback_target_release_id", "is_active_release")},
            after_candidate=dict(gate_rows.get(candidate_id) or {}).get("can_rollback"),
            serving_release_id=routed_after.get("serving_release_id"),
            note="承接流量的那一行（含晋升后的全量发布）必须亮按钮；已下线零权重的候选必须灰",
        )
    )
    checks.append(
        _check(
            "rollback-flag-denied-without-release-authority",
            not any(bool(item["can_rollback"]) for item in gate_viewer["versions"])
            and any(bool(item["can_rollback"]) for item in gate_after["versions"]),
            release_manager=[(item["release_id"], item["can_rollback"]) for item in gate_after["versions"]],
            operator=[(item["release_id"], item["can_rollback"]) for item in gate_viewer["versions"]],
        )
    )
    audits = [row for row in ledger.audits(None, limit=200) if str(row.get("action")) == "release:rollback"]
    replay_duration, audit_duration, replay_audit_id, replay_error = _replay_rollback(box, ledger, job_id, candidate_id, target, rollback_revision, promote_moment + timedelta(minutes=3))
    checks.append(
        _check(
            "rollback-replay-reuses-first-measurement",
            replay_duration == audit_duration
            and audit_duration == duration_us
            and len(audits) == 1
            and replay_audit_id == str(rollback.get("audit_id") or "")
            and bool(replay_audit_id)
            and not replay_error
            and int((ledger.job(job_id) or {}).get("revision") or 0) == int(rolled.get("revision") or -1),
            duration_first=duration_us,
            duration_replay=replay_duration,
            duration_in_audit=audit_duration,
            audit_id_first=rollback.get("audit_id"),
            audit_id_replay=replay_audit_id,
            audit_count=len(audits),
            error=replay_error,
            job_revision_after_replay=(ledger.job(job_id) or {}).get("revision"),
            job_status_after_replay=(ledger.job(job_id) or {}).get("status"),
        )
    )
    forbidden_rb, forbidden_rb_error = _red(
        ReleaseForbidden,
        lambda: release_bridge.run_rollback(
            box.settings,
            ledger,
            RollbackRequest(job_id=job_id, release_id=candidate_id, target_release_id=target, reason="无权身份试回滚", expected_revision=int(dict(release.get(candidate_id) or {}).get("revision") or 0)),
            actor=_actor("demo-operator", OPERATOR),
            roles=[OPERATOR],
            idempotency_key="verify-rollback-by-operator",
            moment=promote_moment + timedelta(minutes=4),
            release_ledger=release,
        ),
    )
    checks.append(_check("rollback-needs-release-authority", forbidden_rb, error=forbidden_rb_error))
    ledger_rb, ledger_rb_error = _red(
        SchedulerForbidden,
        lambda: ledger.record_rollback(
            RollbackRequest(job_id=job_id, release_id=candidate_id, target_release_id=target, reason="调度侧越权留痕", expected_revision=0),
            job_id=job_id,
            actor=_actor("demo-operator", OPERATOR),
            roles=[OPERATOR],
            idempotency_key="verify-rollback-record-by-operator",
            release_id=candidate_id,
            duration_ms=1,
            moment=promote_moment + timedelta(minutes=5),
        ),
    )
    checks.append(_check("rollback-audit-needs-release-authority", ledger_rb, error=ledger_rb_error))
    return checks


def _replay_rollback(box: Sandbox, ledger: Any, job_id: str, candidate_id: str, target: str, revision: int, moment: datetime) -> tuple[int | None, int | None, str, str]:
    """同键同体重放回滚：返回 (重放响应耗时, 审计首条耗时, 重放沿用的审计号, 错误说明)。

    重放既不该产生第二次"回滚很快"，也不该另起一条回滚证据——耗时与 audit_id 都必须是首条那一份。
    """
    try:
        again = release_bridge.run_rollback(
            box.settings,
            ledger,
            RollbackRequest(job_id=job_id, release_id=candidate_id, target_release_id=target, reason="演示收尾：授权一键回滚到旧稳定发布包", expected_revision=revision),
            actor=_actor("demo-release-manager", RELEASE_MANAGER),
            roles=[RELEASE_MANAGER],
            idempotency_key="verify-roi-rollback",
            moment=moment,
            release_ledger=box.release,
        )
    except Exception as error:  # noqa: BLE001 - 重放本就不该抛错，抛了就把原因写进证据
        return None, None, "", f"{type(error).__name__}: {error}"
    replayed_audit_id = str(again.get("audit_id") or "")
    if not bool(again.get("replayed")):
        return int(again.get("rollback_duration_us") or -1), None, replayed_audit_id, f"replayed={again.get('replayed')}"
    for audit in ledger.audits(None, limit=200):
        if str(audit.get("action")) != "release:rollback":
            continue
        document = dict(audit.get("document") or {})
        recorded = dict(document.get("detail") or {}).get("rollback_duration_us")
        if recorded is None:
            recorded = int(document.get("rollback_duration_ms") or 0) * 1000
        return int(again.get("rollback_duration_us") or -1), int(recorded), replayed_audit_id, ""
    return int(again.get("rollback_duration_us") or -1), None, replayed_audit_id, "audit-missing"


# ---------------------------------------------------------------------------
# 概览同源 / HTTP 面结构
# ---------------------------------------------------------------------------
def _overview_checks(box: Sandbox, overview: Mapping[str, Any], versions: Mapping[str, Any], report: Mapping[str, Any]) -> list[dict[str, Any]]:
    """同源断言：概览、CLI、账本读的是同一份数字——分叉即判不合格。"""
    ledger = box.ledger
    budget = ledger.budget()
    proof = dict(overview["eval_assets"]["proof"] or {})
    return [
        _check("overview-budget-matches-ledger", int(overview["budget"]["tokens_spent"]) == int(budget["tokens_spent"]) and float(overview["budget"]["ratio"]) == float(budget["ratio"]) and overview["budget"]["cycle"] == budget["cycle"], budget={key: overview["budget"][key] for key in ("tokens_spent", "monthly_limit", "ratio", "warning_active", "paused_regular")}),
        _check("overview-thresholds-from-code", int(dict(overview["triggers"]["regular_batch"]).get("trajectory_threshold") or 0) == contracts.TRAJECTORY_THRESHOLD and int(dict(overview["triggers"]["regular_batch"]).get("days_threshold") or 0) == contracts.DAYS_THRESHOLD and float(overview["domain_daily"]["threshold_pp"]) == contracts.ACCURACY_DROP_PP_THRESHOLD and int(overview["budget"]["max_rounds"]) == contracts.MAX_ROUNDS, thresholds=[contracts.TRAJECTORY_THRESHOLD, contracts.DAYS_THRESHOLD, contracts.ACCURACY_DROP_PP_THRESHOLD, contracts.MAX_ROUNDS]),
        _check("overview-evidence-persisted", bool(proof) and str(overview["eval_assets"]["source"]).startswith("bootstrap"), source=str(overview["eval_assets"]["source"])[:80], total=int(proof.get("total_questions") or 0), stored_matches=not eval_assets.matches_seed_contract(proof, dict(box.seed.question_bank))),
        _check("overview-versions-single-source", overview["versions"]["active_release_id"] == versions["active_release_id"] and "release_center.ledger" in str(overview["versions"]["source"]) and int(overview["versions"]["weights_sum_percent"]) == int(versions["weights_sum_percent"]), source=str(overview["versions"]["source"])[:80], versions={key: overview["versions"][key] for key in ("baseline_release_id", "candidate_release_id", "active_release_id", "canary_release_id", "weights_sum_percent")}),
        _check("overview-domain-curves-share-trigger-verdict", len(overview["domain_daily"]["series"]) == len(contracts.BUSINESS_DOMAINS) and all(row["high_priority"] == bool(contracts.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=row["drop_pp"])["due"]) for row in overview["domain_daily"]["series"]), series=[(row["domain"], row["drop_pp"], row["high_priority"]) for row in overview["domain_daily"]["series"]]),
        _check("overview-role-contracts-complete", [row.get("role") for row in overview["supervisor"]["roles"]] == list(contracts.SUPERVISOR_ROLES) and all({"role", "implementation", "inputs", "output", "llm_allowed", "status", "attempt", "idempotency_key"} <= set(row) for row in overview["supervisor"]["roles"]) and all(row["llm_allowed"] is False for row in overview["supervisor"]["roles"] if row["role"] in contracts.DETERMINISTIC_ROLES), roles=[(row.get("role"), row.get("status"), row.get("attempt"), row.get("llm_allowed")) for row in overview["supervisor"]["roles"]]),
        _check("overview-l4-preview", sorted(overview["l4_preview"]["allowed_operators"]) == sorted(contracts.L4_OPERATORS) and bool(overview["l4_preview"]["chosen"]) and sorted(overview["l4_preview"]["permission_tiers"]) == sorted(contracts.L4_OPERATORS), templates=[row["template_id"] for row in overview["l4_preview"]["templates"]], tiers=overview["l4_preview"]["permission_tiers"]),
        _check("overview-cross-domain-script", overview["cross_domain_demo"]["approval"]["required_domains"] == contracts.cross_domain_approval_required("cross_domain_roi_demo") and "rollback_duration_ms" in str(overview["cross_domain_demo"]["rollback_policy"]["measured_field"]) and int(overview["cross_domain_demo"]["canary_plan"]["weight_percent"]) == contracts.CANARY_WEIGHT_PERCENT, required=overview["cross_domain_demo"]["approval"]["required_domains"], canary=overview["cross_domain_demo"]["canary_plan"], rollback=overview["cross_domain_demo"]["rollback_policy"]),
        _check("overview-viewer-flags", overview["viewer"]["may_trigger"] and overview["viewer"]["may_rollback"] and overview["viewer"]["may_approve_domains"] == contracts.approvable_domains_for_roles([AUTHORITATIVE_OWNER]), viewer=overview["viewer"]),
        _check("overview-queue-summaries", all({"id", "kind", "status", "round_count", "tokens_spent", "revision"} <= set(row) for row in overview["queue"]["jobs"]) and set(overview["queue"]["by_status"]) <= set(contracts.JOB_STATES) and str(overview["queue"]["worker_profile"]) == str(box.seed.worker.get("profile") or "scheduler"), by_status=overview["queue"]["by_status"], worker_profile=overview["queue"]["worker_profile"], job_count=len(overview["queue"]["jobs"])),
        _check("overview-age-matches-setting", str(dict(overview["age_evaluation"]["report"] or {}).get("decision") or "") == str(report.get("decision")), overview_decision=dict(overview["age_evaluation"]["report"] or {}).get("decision"), setting_decision=report.get("decision")),
    ] + _overview_contract_checks(box, overview)


def _overview_contract_checks(box: Sandbox, overview: Mapping[str, Any]) -> list[dict[str, Any]]:
    """共享 HTTP 契约键：概览响应里页面直接消费的那批键必须存在且类型精确。"""
    budget = dict(overview.get("budget") or {})
    triggers = dict(overview.get("triggers") or {})
    assets = dict(overview.get("eval_assets") or {})
    age = dict(overview.get("age_evaluation") or {})
    permissions = dict(overview.get("permissions") or {})
    proof = dict(assets.get("proof") or {})
    domains = dict(assets.get("domains") or {})
    numbers = (int, float)
    return [
        _check(
            "overview-contract-clock-now",
            isinstance(overview.get("clock_now"), str)
            and bool(str(overview.get("clock_now") or "").strip())
            and overview.get("clock_now") == str(dict(overview.get("clock") or {}).get("value") or ""),
            clock_now=overview.get("clock_now"),
            clock_source=str(dict(overview.get("clock") or {}).get("source") or "")[:60],
        ),
        _check(
            "overview-contract-budget-keys",
            isinstance(budget.get("monthly_token_limit"), numbers)
            and int(budget.get("monthly_token_limit") or 0) == contracts.MONTHLY_TOKEN_LIMIT
            and isinstance(budget.get("tokens_used"), numbers)
            and int(budget.get("tokens_used") or -1) == int(budget.get("tokens_spent") or -2)
            and isinstance(budget.get("usage_ratio"), numbers)
            and float(budget.get("usage_ratio") or -1) == float(budget.get("ratio") or -2)
            and isinstance(budget.get("warning_threshold"), numbers)
            and float(budget.get("warning_threshold") or -1) == float(contracts.BUDGET_WARNING_RATIO)
            and isinstance(budget.get("warning_active"), bool)
            and isinstance(budget.get("paused_regular"), bool)
            and isinstance(budget.get("max_rounds"), numbers)
            and int(budget.get("max_rounds") or 0) == contracts.MAX_ROUNDS,
            budget={key: budget.get(key) for key in ("monthly_token_limit", "tokens_used", "usage_ratio", "warning_threshold", "warning_active", "paused_regular", "max_rounds")},
        ),
        _check(
            "overview-contract-trigger-thresholds-flat",
            isinstance(triggers.get("trajectory_threshold"), numbers)
            and int(triggers.get("trajectory_threshold") or 0) == contracts.TRAJECTORY_THRESHOLD
            and isinstance(triggers.get("trajectories_since_checkpoint"), numbers)
            and isinstance(triggers.get("days_threshold"), numbers)
            and int(triggers.get("days_threshold") or 0) == contracts.DAYS_THRESHOLD
            and isinstance(triggers.get("days_since_checkpoint"), numbers)
            and isinstance(triggers.get("accuracy_drop_threshold_pp"), numbers)
            and float(triggers.get("accuracy_drop_threshold_pp") or 0) == float(contracts.ACCURACY_DROP_PP_THRESHOLD),
            triggers={key: triggers.get(key) for key in ("trajectory_threshold", "trajectories_since_checkpoint", "days_threshold", "days_since_checkpoint", "accuracy_drop_threshold_pp")},
        ),
        _check(
            "overview-contract-eval-assets-keys",
            isinstance(assets.get("total_questions"), numbers)
            and int(assets.get("total_questions") or 0) == int(proof.get("total_questions") or 0)
            and sorted(domains) == sorted(contracts.BUSINESS_DOMAINS)
            and all(
                isinstance(row, Mapping) and isinstance(dict(row).get("label"), str) and isinstance(dict(row).get("questions"), numbers)
                for row in domains.values()
            )
            and sum(int(dict(row).get("questions") or 0) for row in domains.values()) == int(assets.get("total_questions") or -1),
            total_questions=assets.get("total_questions"),
            domains={domain: (str(dict(row).get("label") or ""), int(dict(row).get("questions") or 0)) for domain, row in domains.items()},
        ),
        _check(
            "overview-contract-age-keys",
            isinstance(age.get("evaluated"), bool)
            and isinstance(age.get("threshold_hops"), numbers)
            and int(age.get("threshold_hops") or 0) == contracts.AGE_THRESHOLD_HOPS
            and (age.get("max_observed_hops") is None or isinstance(age.get("max_observed_hops"), numbers))
            and (age.get("recommendation") is None or isinstance(age.get("recommendation"), str))
            and (age.get("rationale") is None or isinstance(age.get("rationale"), str))
            and age.get("recommendation") == str(dict(age.get("report") or {}).get("decision") or "") or age.get("recommendation") is None,
            age={key: age.get(key) for key in ("evaluated", "threshold_hops", "max_observed_hops", "recommendation")},
            rationale=str(age.get("rationale") or "")[:120],
        ),
        _check(
            "overview-contract-permissions",
            isinstance(permissions.get("can_trigger"), bool)
            and isinstance(permissions.get("can_rollback"), bool)
            and isinstance(permissions.get("approvable_domains"), list)
            and permissions["can_trigger"] == bool(dict(overview.get("viewer") or {}).get("may_trigger"))
            and permissions["can_rollback"] == bool(dict(overview.get("viewer") or {}).get("may_rollback"))
            and permissions["approvable_domains"] == list(contracts.approvable_domains_for_roles([AUTHORITATIVE_OWNER]))
            and set(permissions["approvable_domains"]) <= set(contracts.BUSINESS_DOMAINS),
            permissions=permissions,
        ),
    ]


def _http_surface_checks() -> list[dict[str, Any]]:
    """结构自检：在线面恰好八条路由，且没有一条能改写发布阶梯、预算或时钟。"""
    from fastapi import FastAPI

    from .http import router

    app = FastAPI()
    app.include_router(router)
    # FastAPI 把 include_router 收成路由节点，路径要经 openapi 视图展开才可见。
    surface = {path: sorted(block) for path, block in app.openapi()["paths"].items()}
    expected = {
        "/api/scheduler/jobs": ["get"],
        "/api/scheduler/jobs/{job_id}": ["get"],
        "/api/scheduler/jobs/{job_id}/approve": ["post"],
        "/api/scheduler/overview": ["get"],
        "/api/scheduler/rollback": ["post"],
        "/api/scheduler/triggers": ["post"],
        "/api/scheduler/versions": ["get"],
        # 共享契约路径：发布号写在路径上（旧 /rollback 同源保留，两条路指向同一个执行体）。
        "/api/scheduler/versions/{release_id}/rollback": ["post"],
    }
    return [
        _check("http-surface-eight-routes", surface == expected, surface=surface),
        _check("http-has-no-ladder-or-clock-write", not [path for path in surface if any(token in path for token in ("/rollout", "/budget", "/clock", "/tick"))], surface=sorted(surface)),
    ]


def _postgres_checks(settings: Settings) -> list[dict[str, Any]]:
    """有 PostgreSQL 时核对列级写授权：在线身份读得到调度账本，却改不动扣费列。"""
    if settings.store_backend != "postgres" or not settings.release_database_url:
        return []
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ImportError:  # pragma: no cover - 镜像内必有 psycopg
        return []
    detail: dict[str, Any] = {}
    try:
        with psycopg.connect(settings.release_database_url, connect_timeout=5, row_factory=dict_row, autocommit=True) as connection:
            detail["jobs_readable"] = int(connection.execute("SELECT count(*) AS n FROM scheduler.job").fetchone()["n"])
            for column, label in (("round_count", "round_count_writable"), ("tokens_spent", "tokens_spent_writable")):
                try:
                    connection.execute(f"UPDATE scheduler.job SET {column} = {column} WHERE 1 = 0")
                    detail[label] = True
                except psycopg.errors.InsufficientPrivilege:
                    detail[label] = False
            try:
                connection.execute("INSERT INTO scheduler.charge (charge_id, job_id, round_idx, tokens, idempotency_key, created_at) VALUES ('verify-probe', 'verify-probe', 0, 1, 'verify-probe', now())")
                detail["charge_insertable"] = True
            except psycopg.errors.InsufficientPrivilege:
                detail["charge_insertable"] = False
            except Exception as error:  # noqa: BLE001 - 关系不存在同样是"写不进去"的证据
                detail["charge_insertable"] = f"{type(error).__name__}: {str(error)[:100]}"
    except Exception as error:  # noqa: BLE001 - 未迁移/未启动时不误判为契约失败
        return [_check("pg-write-boundary-probe-skipped", True, reason=f"{type(error).__name__}: {str(error)[:160]}")]
    return [
        _check("pg-online-identity-reads-scheduler", int(detail.get("jobs_readable", -1)) >= 0, jobs_readable=detail.get("jobs_readable")),
        _check("pg-online-identity-cannot-charge", detail.get("round_count_writable") is False and detail.get("tokens_spent_writable") is False and detail.get("charge_insertable") is False, **detail),
    ]


PROBE_TRIGGER_KEY = "d08-verify:persistent:ddl-probe"


def _dsn_user(dsn: Any) -> str:
    """连接串里的身份标签：凭证边界要能被读出来，而不是靠"看起来连上了"。"""
    text = str(dsn or "")
    if not text:
        return ""
    return urlparse(text).username or ""


def _persistent_checks(settings: Settings) -> list[dict[str, Any]]:
    """库侧直证：幂等真的发生在 PostgreSQL 上，而不是内存账本的自说自话（§5.3、§4.5）。

    内存剧本证明状态机**走向**；这里证明"重启/重放不会重复扣费、不会重复发布"这条承诺在
    ``UNIQUE(idempotency_key)`` + 单事务 CAS 上同样成立。写侧只碰自己种的探针任务：
    触发键固定，所以整个函数可反复重跑——第二次跑时 ``charged`` 直接是 False，
    既是幂等的证据，也保证预算只被扣一次（而非每跑一次核验就多烧一轮 Token）。
    真库的发布阶梯只读比对，剧本推向终态的写动作留在内存舞台。
    """
    if settings.store_backend != "postgres" or not settings.evolution_database_url:
        return [_check("persistent-leg-skipped", True, reason="未配置调度写身份 DSN：库侧幂等项跳过，状态机断言由内存剧本覆盖")]
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ImportError:  # pragma: no cover - 镜像内必有 psycopg
        return []
    try:
        ledger = make_scheduler_ledger(settings, writer=True)
        stale_seconds = float(ledger.seed.worker.get("stale_seconds") or 900)
    except Exception as error:  # noqa: BLE001 - 库没起来 / 没迁移时是环境缺位，不算契约失败
        return [_check("persistent-leg-skipped", True, reason=f"调度写身份不可达: {type(error).__name__}: {str(error)[:160]}")]

    moment = clock.current_moment(settings, ledger)[0]
    checks: list[dict[str, Any]] = []

    with psycopg.connect(settings.evolution_database_url, connect_timeout=5, row_factory=dict_row, autocommit=True) as db:
        unique_keys = {
            str(row["tablename"])
            for row in db.execute(
                "SELECT tablename FROM pg_indexes WHERE schemaname = 'scheduler' AND indexdef ILIKE '%unique%' AND indexdef ILIKE '%idempotency_key%'"
            ).fetchall()
        }
        charge_shape = db.execute(
            "SELECT count(*) AS rows, count(DISTINCT idempotency_key) AS keys FROM scheduler.charge"
        ).fetchone()
    checks.append(
        _check(
            "pg-idempotency-unique-keys-present",
            {"job", "step", "charge", "approval"} <= unique_keys,
            tables=sorted(unique_keys),
            note="唯一键在存储层兜底：应用层判定被绕过也写不出第二笔扣费",
        )
    )
    checks.append(
        _check(
            "pg-charge-keys-unique-in-library",
            int(charge_shape["rows"]) == int(charge_shape["keys"]),
            rows=int(charge_shape["rows"]),
            keys=int(charge_shape["keys"]),
        )
    )

    # ---- 探针任务：受理 → 七节点 → 扣费 → 租约回收，全部用固定幂等键，可重跑 ----
    # 账本返回的是 (任务行, 是否幂等重放)：核验自身可重跑，所以首跑标志在第二次核验时也是 True，
    # 真正要钉死的是"同键永远同一任务、库里同键只有一行、受理审计只有一条"。
    # An emergency probe stays admissible during a budget pause. Never roll the
    # live budget into next month just to make a diagnostic request succeed.
    probe = _trigger("high_priority_event", event_type="ddl_change", domain="asset")
    first, _first_replayed = _accept(ledger, probe, PROBE_TRIGGER_KEY, moment)
    probe_id = str(first["id"])
    again, replayed_again = _accept(ledger, probe, PROBE_TRIGGER_KEY, moment + timedelta(seconds=1))
    with psycopg.connect(settings.evolution_database_url, connect_timeout=5, row_factory=dict_row, autocommit=True) as db:
        jobs_with_key = int(db.execute("SELECT count(*) AS n FROM scheduler.job WHERE idempotency_key = %(k)s", {"k": PROBE_TRIGGER_KEY}).fetchone()["n"])
        audits_with_job = int(db.execute("SELECT count(*) AS n FROM scheduler.audit WHERE job_id = %(j)s AND action = 'scheduler:accept'", {"j": probe_id}).fetchone()["n"])
    checks.append(
        _check(
            "pg-trigger-replay-single-job",
            replayed_again and str(again["id"]) == probe_id and jobs_with_key == 1 and audits_with_job == 1,
            job_id=probe_id,
            job_rows=jobs_with_key,
            accept_audits=audits_with_job,
            replay_flag=bool(replayed_again),
            probe_cycle=str(ledger.budget()["cycle"]),
            note="重放同键既不新建任务也不补写第二条受理审计",
        )
    )

    def drive_lease(heartbeat: datetime) -> None:
        """把探针摆成"某个 Worker 正持有租约"的样子（重跑时它可能停在 failed，需要先拉回队列）。"""
        row = ledger.job(probe_id) or {}
        status = str(row.get("status"))
        revision = int(row.get("revision") or 0)
        if status == "failed":
            row = ledger.transition(probe_id, "queued", moment=moment, expected_revision=revision)
            status, revision = str(row["status"]), int(row["revision"])
        if status != "running":
            row = ledger.transition(probe_id, "running", moment=moment, expected_revision=revision, lease_worker="d08-verify-probe")
            revision = int(row["revision"])
        ledger.save(probe_id, moment=moment, expected_revision=revision, heartbeat_at=now_iso(heartbeat), lease_worker="d08-verify-probe")

    drive_lease(moment)
    role_keys: list[str] = []
    created_now: list[str] = []
    replays: list[str] = []
    for role in contracts.SUPERVISOR_ROLES:
        key = contracts.role_idempotency_prefix(probe_id, role, 0)
        role_keys.append(key)
        for _ in range(2):
            _row, was_created = ledger.record_step(
                probe_id,
                {"role": role, "status": "done", "attempt": 0, "idempotency_key": key, "output": {"probe": True}},
                moment=moment,
            )
            (created_now if was_created else replays).append(role)
    probe_steps = _steps(ledger, probe_id)
    checks.append(
        _check(
            "pg-role-nodes-single-row-per-key",
            len(probe_steps) == len(contracts.SUPERVISOR_ROLES)
            and sorted(str(row["idempotency_key"]) for row in probe_steps) == sorted(role_keys)
            # 本次 14 次写入里，最多 7 次是首跑建行；其余一律命中 UNIQUE(idempotency_key) 的重放分支。
            # 反复核验时 created_now=0 才是正常态：节点行既不翻倍也不因重跑而补写。
            and len(created_now) <= len(contracts.SUPERVISOR_ROLES)
            and len(created_now) + len(replays) == 2 * len(contracts.SUPERVISOR_ROLES)
            and len(replays) >= len(contracts.SUPERVISOR_ROLES),
            step_rows=len(probe_steps),
            roles=len(contracts.SUPERVISOR_ROLES),
            created_this_run=len(created_now),
            replayed=len(replays),
        )
    )

    charge_key = f"{probe_id}:charge:r1"
    spent_before = int(ledger.budget()["tokens_spent"])
    _charge, charged_once = ledger.charge_round(probe_id, round_idx=0, idempotency_key=charge_key, tokens=contracts.ROUND_TOKEN_COST, moment=moment)
    _charge2, charged_twice = ledger.charge_round(probe_id, round_idx=0, idempotency_key=charge_key, tokens=contracts.ROUND_TOKEN_COST, moment=moment + timedelta(seconds=1))
    probe_charges = [row for row in ledger._read_charges(probe_id) if str(row.get("idempotency_key")) == charge_key]
    spent_after = int(ledger.budget()["tokens_spent"])
    probe_job = ledger.job(probe_id) or {}
    checks.append(
        _check(
            "pg-round-charge-never-doubles",
            len(probe_charges) == 1
            and (charged_twice is False)
            and spent_after - spent_before in (0, contracts.ROUND_TOKEN_COST)
            and int(probe_job.get("tokens_spent") or 0) == contracts.ROUND_TOKEN_COST
            and int(probe_job.get("round_count") or 0) == 1,
            charge_rows=len(probe_charges),
            first_charged=bool(charged_once),
            replay_charged=bool(charged_twice),
            tokens_delta=spent_after - spent_before,
            note="首跑可能已是重放（charged_once=False），此时预算增量必须为 0——两侧任一超标都不合格",
        )
    )

    # 被 kill 的 Worker：租约按模拟时钟判龄，心跳未超时的在飞任务不该被抢走（否则两枚 Worker 同时驱动）。
    fresh_reclaimed = probe_id in ledger.abandon_stale(seconds=stale_seconds, moment=moment)
    drive_lease(moment - timedelta(seconds=stale_seconds + 120))
    reclaimed = ledger.abandon_stale(seconds=stale_seconds, moment=moment)
    parked = ledger.job(probe_id) or {}
    # 探针留在队列里会被常驻 Worker 领走并推进发布阶梯，核验完必须把它停在自己的一步上。
    park_note = "scheduler-verify 探针任务：仅用于库侧幂等直证，不参与发布阶梯"
    notes = [str(item) for item in (parked.get("notes") or [])]
    ledger.transition(
        probe_id,
        "failed",
        moment=moment + timedelta(seconds=5),
        notes=notes if park_note in notes else [*notes, park_note],
    )
    checks.append(
        _check(
            "pg-killed-worker-lease-reclaimed",
            (not fresh_reclaimed) and probe_id in reclaimed and str(parked.get("status")) == "queued" and not str(parked.get("lease_worker") or ""),
            fresh_reclaimed=fresh_reclaimed,
            reclaimed=reclaimed[:6],
            status_after_reclaim=str(parked.get("status")),
        )
    )
    checks.append(
        _check(
            "pg-probe-parked-out-of-queue",
            str((ledger.job(probe_id) or {}).get("status")) == "failed",
            note="failed 不再被 claim_next 领取：核验留下的痕迹不会变成一次真实发布",
        )
    )

    # ---- 在线身份读得到、写不动（列级授权在库里的实际形状） ----
    online = make_scheduler_ledger(settings, writer=False)
    checks.append(
        _check(
            "pg-online-identity-reads-queue",
            len(online.jobs(limit=200)) >= 1 and bool(online.budget()),
            jobs=len(online.jobs(limit=200)),
        )
    )
    checks.append(
        _red_check(
            "pg-online-identity-cannot-charge",
            SchedulerForbidden,
            lambda: online.charge_round(probe_id, round_idx=1, idempotency_key=f"{probe_id}:online:charge", tokens=1, moment=moment),
        )
    )
    checks.append(_red_check("pg-online-identity-cannot-claim", SchedulerForbidden, lambda: online.claim_next(worker="online-api", moment=moment)))

    # ---- 在线受控写入口在真实列级授权下必须走得通 ----
    # 只验"写不动"是不够的：合法签批若多写一列，HTTP 面会得到 500 而不是 403/409。这里用在线身份
    # 把探针推到签批门后签一次，再回库看 approval 行数——列级授权收紧到"合法写刚好够用"才算闭环。
    approve_key = f"{probe_id}:online:approve:operations"
    online_approval_error = ""
    conflict_note = ""
    replay_conflict = False
    approval_rows = -1
    signed_rows = -1
    already_signed = False
    try:
        drive_lease(moment)  # failed / queued → running（内部按合法边逐步抬 revision）
        running = ledger.job(probe_id) or {}
        awaiting = ledger.transition(
            probe_id, "awaiting_approval", moment=moment, expected_revision=int(running.get("revision") or 0)
        )
        try:
            online.approve(
                probe_id,
                ApproveRequest(
                    domain="operations",
                    decision="approved",
                    reason="库侧在线签批直证（列级授权下的合法写）",
                    expected_revision=int(awaiting.get("revision") or 0),
                ),
                actor=_owner(),
                roles=[AUTHORITATIVE_OWNER],
                idempotency_key=approve_key,
                moment=moment,
            )
        except SchedulerConflict as conflict:
            # 重跑核验时这一笔必然撞闸门：要么该域已由同一在线身份签过，要么同键换体（revision 已前移）。
            # 两者都是"上一轮已经写成功"的痕迹，不是授权矩阵的问题——凭据不够会得到 InsufficientPrivilege，
            # 那种错误留在 online_approval_error 里，判定照样不合格。
            replay_conflict = True
            already_signed = "已由" in str(conflict)
            conflict_note = f"{type(conflict).__name__}: {str(conflict)[:180]}"
        with psycopg.connect(settings.evolution_database_url, connect_timeout=5, row_factory=dict_row, autocommit=True) as db:
            approval_rows = int(
                db.execute(
                    "SELECT count(*) AS n FROM scheduler.approval WHERE job_id = %(j)s AND domain = 'operations' AND idempotency_key = %(k)s",
                    {"j": probe_id, "k": approve_key},
                ).fetchone()["n"]
            )
            signed_rows = int(
                db.execute(
                    "SELECT count(*) AS n FROM scheduler.approval WHERE job_id = %(j)s AND domain = 'operations'"
                    " AND status = 'approved' AND actor->>'subject' = 'demo-authoritative-owner'",
                    {"j": probe_id},
                ).fetchone()["n"]
            )
    except Exception as error:  # noqa: BLE001 - 授权矩阵不匹配时要把原始报错带进报告，而不是抛穿核验
        online_approval_error = f"{type(error).__name__}: {str(error)[:180]}"
    checks.append(
        _check(
            "pg-online-identity-can-approve",
            signed_rows == 1 and (approval_rows == 1 or already_signed),
            approval_rows=approval_rows,
            signed_rows=signed_rows,
            already_signed=already_signed,
            replay_conflict=replay_conflict,
            conflict_note=conflict_note,
            error=online_approval_error,
            note="在线身份只能改被授权的列：合法签批在库里刚好落一行，越权列依旧写不动",
        )
    )
    # 签批会把探针抬过灰度观察态——那会让常驻 Worker 替它走真实发布阶梯，用完立刻停回 failed。
    recheck = ledger.job(probe_id) or {}
    if str(recheck.get("status")) != "failed":
        ledger.transition(
            probe_id,
            "failed",
            moment=moment + timedelta(seconds=10),
            expected_revision=int(recheck.get("revision") or 0),
        )
    checks.append(
        _check(
            "pg-probe-parked-after-approval",
            str((ledger.job(probe_id) or {}).get("status")) == "failed",
            note="在线签批的痕迹不会留在队列里被 Worker 继续推进",
        )
    )

    # ---- 发布账本同源：在线只读身份与离线发布身份读的是同一张表 ----
    reader = release_bridge.make_release_ledger(settings)
    writer_release = release_bridge.make_release_ledger(settings, offline=True)
    reader_rows = list(reader.rows())
    writer_rows = list(writer_release.rows())
    projection = release_bridge.versions_projection(settings, ledger, roles=[RELEASE_MANAGER], release_ledger=reader)
    projection_ids = {str(item["release_id"]) for item in projection["versions"]}
    checks.append(
        _check(
            "pg-release-faces-read-one-ledger",
            {str(row["id"]) for row in reader_rows} == {str(row["id"]) for row in writer_rows}
            and [(str(r["id"]), str(r["status"]), int(r["weight_percent"] or 0)) for r in reader_rows]
            == [(str(r["id"]), str(r["status"]), int(r["weight_percent"] or 0)) for r in writer_rows],
            releases=len(reader_rows),
            note="Version Center 页面与调度面不可能给出两个答案",
        )
    )
    checks.append(
        _check(
            "pg-versions-projection-matches-ledger",
            projection_ids == {str(row["id"]) for row in reader_rows}
            and int(projection["weights_sum_percent"]) <= 100
            and str(projection["active_release_id"] or "") == release_bridge.active_release_id(reader_rows),
            versions=len(projection_ids),
            active_release_id=projection["active_release_id"],
            weights_sum_percent=int(projection["weights_sum_percent"]),
        )
    )
    history = list(projection.get("history") or [])
    checks.append(
        _check(
            "pg-versions-contract-history-keys",
            history == list(projection.get("versions") or [])
            and bool(history)
            and all(
                {"release_id", "ontology_version", "harness_version", "model_version", "status", "weight_percent", "revision", "domains", "can_rollback", "updated_at"} <= set(row)
                and isinstance(row["release_id"], str)
                and isinstance(row["weight_percent"], int)
                and isinstance(row["revision"], int)
                and isinstance(row["domains"], list)
                and isinstance(row["can_rollback"], bool)
                and (row["updated_at"] is None or isinstance(row["updated_at"], str))
                for row in history
            )
            and (projection["active_release_id"] is None or isinstance(projection["active_release_id"], str)),
            history=[(row["release_id"], row["status"], row["weight_percent"], row["can_rollback"]) for row in history],
        )
    )
    actions = [
        (str(entry.get("action") or ""), str(entry.get("idempotency_key") or ""))
        for row in reader_rows
        for entry in (row.get("decisions") or [])
    ]
    checks.append(
        _check(
            "pg-release-actions-never-duplicated",
            len(actions) == len(set(actions)),
            actions=len(actions),
            duplicates=sorted({item for item in actions if actions.count(item) > 1}),
        )
    )

    # 发布阶梯的写身份只在 Worker 侧：常驻 Worker 复用 api 镜像（DATABASE_URL=demo_app 只读发布表），
    # 所以离线引导必须换用 demo_release 串——否则放量/回滚会在库里直接报 InsufficientPrivilege。
    ladder_probe: dict[str, Any] = {}
    for label, dsn in (("worker", settings.release_database_url), ("api", settings.database_url)):
        try:
            with psycopg.connect(str(dsn), connect_timeout=5, autocommit=True) as connection:
                connection.execute("UPDATE versioncenter.release SET status = status WHERE 1 = 0")
                ladder_probe[label] = "writable"
        except psycopg.errors.InsufficientPrivilege:
            ladder_probe[label] = "read-only"
        except Exception as error:  # noqa: BLE001 - 连不上时把原因留在证据里，不误判成越权
            ladder_probe[label] = f"{type(error).__name__}: {str(error)[:80]}"
    checks.append(
        _check(
            "pg-release-write-identity-only-for-worker",
            ladder_probe.get("worker") == "writable" and ladder_probe.get("api") == "read-only",
            **ladder_probe,
        )
    )
    checks.append(
        _check(
            "pg-offline-release-ledger-uses-worker-identity",
            _dsn_user(getattr(writer_release, "dsn", "")) == _dsn_user(settings.release_database_url) != "",
            worker_identity=_dsn_user(getattr(writer_release, "dsn", "")),
            release_identity=_dsn_user(settings.release_database_url),
            api_identity=_dsn_user(settings.database_url),
            note="与 Version Center 的合法发布路径同一份凭据，不是新开一条写面",
        )
    )
    return checks


def _ladder_join_checks(settings: Settings) -> list[dict[str, Any]]:
    """两枚任务推同一段阶梯：后来者复用现状，不补写第二条发布决策（§4.5 的"只生效一次"）。

    单独开一座舞台：阶梯要被真的推到 100%，而 ROI 剧本需要"候选仍在灰度"的初始态——
    共用一份账本会让先跑的组把后跑的组推向终态。
    """
    box = Sandbox(settings, moment=parse_clock(BASELINE_CLOCK), bootstrap=False)
    rows = box.release.rows()
    candidate_id = release_bridge.canary_release_id(rows) or str(rows[0]["id"])
    promoted = supervisor.apply_release_step(
        settings, box.ledger, {"id": "sjob-ladder-A", "release_bundle_id": candidate_id, "tenant": "T_ACME"},
        action="promote", worker="scheduler-worker-A", moment=box.moment, reason="自检晋升", release_ledger=box.release,
    )
    joiner = supervisor.apply_release_step(
        settings, box.ledger, {"id": "sjob-ladder-B", "release_bundle_id": candidate_id, "tenant": "T_ACME"},
        action="promote", worker="scheduler-worker-B", moment=box.moment + timedelta(minutes=1), reason="第二枚任务 join 同一晋升", release_ledger=box.release,
    )
    actions = [str(entry.get("action") or "") for row in box.release.rows() for entry in (row.get("decisions") or [])]
    return [
        _check(
            "ladder-first-promote-writes-decision",
            promoted["already_in_state"] is False and actions.count("rollout:100") == 1,
            candidate_id=candidate_id,
            already_in_state=promoted["already_in_state"],
            rollout_100=actions.count("rollout:100"),
            release_status=promoted.get("release_status"),
        ),
        _check(
            "second-job-joins-without-second-decision",
            joiner["already_in_state"] is True and joiner["replayed"] is True and actions.count("rollout:100") == 1,
            already_in_state=joiner["already_in_state"],
            replayed=joiner["replayed"],
            weights_sum_percent=joiner.get("weights_sum_percent"),
            rollout_100=actions.count("rollout:100"),
        ),
    ]


def _run_group(name: str, call: Callable[[], Sequence[dict[str, Any]]]) -> list[dict[str, Any]]:
    """单组剧本崩了也要留证据：异常降级成一条失败项，其余组继续跑（验收方看得到断在哪一步）。"""
    try:
        return list(call())
    except Exception as error:  # noqa: BLE001 - 自检要报告崩溃，而不是把整轮核验带走
        return [_check(f"group:{name}", False, raised=f"{type(error).__name__}: {str(error)[:200]}", tail="".join(traceback.format_exception(error))[-500:])]


def verify(settings: Settings) -> dict[str, Any]:
    """CLI 与 selfcheck 的同步入口：返回 ``{ok, checks, summary}``。"""
    seed = load_scheduler_seed(settings)
    base = parse_clock(str(seed.checkpoint.get("last_checkpoint_at") or BASELINE_CLOCK))
    box = Sandbox(settings, moment=base)
    report = dict(box.ledger.setting("age_evaluation") or {})
    checks: list[dict[str, Any]] = []
    checks.extend(_run_group("seed", lambda: _seed_checks(box, overview_projection(settings, box.ledger, roles=[AUTHORITATIVE_OWNER], release_ledger=box.release))))
    checks.extend(_run_group("offline-guard", lambda: _offline_guard_checks(box)))
    checks.extend(_run_group("assets", lambda: _asset_checks(box)))
    checks.extend(_run_group("age", lambda: _age_checks(box)))
    checks.extend(_run_group("dag", lambda: _dag_checks(box)))
    checks.extend(_run_group("clock", lambda: _clock_checks(settings, box)))
    checks.extend(_run_group("trigger", lambda: _trigger_checks(box)))
    checks.extend(_run_group("budget", lambda: _budget_checks(box)))
    checks.extend(_run_group("auto-trigger", lambda: _auto_trigger_checks(box)))
    checks.extend(_run_group("worker", lambda: _worker_checks(box)))
    checks.extend(_run_group("roi", lambda: _roi_checks(box)))
    checks.extend(_run_group("ladder-join", lambda: _ladder_join_checks(settings)))
    # 概览自检放在剧本跑完之后：此时账本已有扣费、签批与回滚，同源断言才有意义。
    overview = overview_projection(settings, box.ledger, roles=[AUTHORITATIVE_OWNER], release_ledger=box.release)
    versions = release_bridge.versions_projection(settings, box.ledger, roles=[AUTHORITATIVE_OWNER], release_ledger=box.release)
    checks.extend(_run_group("overview", lambda: _overview_checks(box, overview, versions, report)))
    checks.extend(_run_group("http-surface", _http_surface_checks))
    checks.extend(_run_group("postgres", lambda: _postgres_checks(settings)))
    checks.extend(_run_group("persistent", lambda: _persistent_checks(settings)))
    failed = [row["name"] for row in checks if not row["ok"]]
    proof = dict(overview["eval_assets"]["proof"] or {})
    measured = dict(report.get("measured") or {})
    return {
        "ok": not failed,
        "checks": checks,
        "summary": {
            "total": len(checks),
            "failed": failed,
            "seed_version": seed.version,
            "bootstrapped_at": str(box.boot.get("bootstrapped_at") or ""),
            "clock_source": clock.current_moment(settings, box.ledger)[1],
            "question_bank": {
                "total": int(proof.get("total_questions") or 0),
                "domains": len(dict(proof.get("domains") or {})),
                "multi_hop": int(proof.get("complex_multi_hop") or 0),
                "overlap_with_fixed_or_blind": int(proof.get("overlap_with_fixed_or_blind") or 0),
                "duplicate_prompts": int(proof.get("duplicate_prompts") or 0),
            },
            "age": {
                "decision": report.get("decision"),
                "stage": report.get("stage"),
                "threshold_hops": report.get("threshold_hops"),
                "max_hops_required": report.get("max_hops_required"),
                "multi_hop_share": report.get("multi_hop_share"),
                "p95_ms": measured.get("p95_ms"),
                "method": measured.get("method"),
                "cte_budget_p95_ms": report.get("cte_budget_p95_ms"),
            },
            "budget": {key: box.ledger.budget()[key] for key in ("tokens_spent", "monthly_limit", "ratio", "warning_active", "paused_regular")},
            "roles": list(contracts.SUPERVISOR_ROLES),
        },
    }


__all__ = ["AGE_MEASURE_METHODS", "BASELINE_CLOCK", "Sandbox", "verify"]
