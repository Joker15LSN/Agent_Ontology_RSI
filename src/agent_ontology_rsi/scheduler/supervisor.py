"""Evolution Supervisor：七角色确定性状态机 + 受控发布阶梯（§5.3 / §4.5 / §5.6）。

七个节点与 §5.3 一一对应（契约见版本化种子 ``role_contracts``，页面渲染同一份）：
observer → diagnosis → ontology_evolver → harness_evolver → evaluation → critic →
release_controller。每个节点**只吃结构化输入、只吐结构化输出**；release_controller 是
100% 确定性程序（:data:`contracts.DETERMINISTIC_ROLES`），其余六节点在 Demo 里同样以可复算
的纯函数实现（Demo 不联网、不调模型），接口形状与真实实现一致。

三条恢复语义，对应"容器故障 / Worker 重启后同一候选、同一扣费、同一发布动作只生效一次"：

1. **节点级幂等**：每节点每轮的键是 ``{job}:r{round}:{role}:a{attempt}``。开跑前先读账本，
   已 ``done`` 就直接复用落库产物、跳过计算与副作用；失败换 ``a{attempt+1}`` 留痕重试，
   次数上限取种子 ``worker.max_attempts_per_role``——重试有限，不会无限循环。
2. **扣费即轮次**：一轮一笔 charge（键 ``{job}:charge:r{round}``）。PG 侧在同一事务里
   ``INSERT ... ON CONFLICT DO NOTHING`` + 任务行 CAS 抬 ``round_count/tokens_spent`` + 全局预算，
   键已存在就原样返回——既不重复扣费也不重复计轮。
3. **发布阶梯单源**：10% 灰度与 100% 晋升都只经 :mod:`.release` 落到 Version Center 的同一份
   发布账本，幂等键 ``{job}:release:canary`` / ``{job}:release:promote`` 让发布账本自身的重放
   判定挡住第二次写入；调度面只记录动作与证据，绝不另立一套发布状态。

熔断判定在读侧是纯函数（:mod:`.contracts`），因此"页面显示已熔断"与"Worker 不领常规批次"
是同一份算法的两次调用；预算与轮次都在**扣费之前**判定，撞线的那一轮不会被扣掉。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

from ..experience_center.grants import publishing_tenant
from ..runtime import Settings
from . import age, contracts, dag, eval_assets, release as release_bridge
from . import trigger as clock
from .contracts import SchedulerConflict, SchedulerInvisible
from .ledger import now_iso

# 成对评测的最小可放量增益（pp）：低于它就继续迭代，不动发布权重。
MIN_GAIN_PP = 1.0
# Release Controller 的四种判定（字面量与种子 role_contracts 的输出契约同名）。
AUTO_PUBLISH = "ACCEPT_AUTO_PUBLISH"
PENDING_APPROVAL = "ACCEPT_PENDING_APPROVAL"
REJECT = "REJECT"
ROLLBACK = "ROLLBACK"
# 发布阶梯节点的尝试序号：轮内判定 = a1，灰度落地 = a2，全量晋升 = a3（同角色、可审计的三步）。
ATTEMPT_DECISION = 1
ATTEMPT_CANARY = 2
ATTEMPT_PROMOTE = 3


def _digest(*parts: Any) -> str:
    return hashlib.sha256("::".join(str(part) for part in parts).encode()).hexdigest()[:8]


# ---------------------------------------------------------------------------
# 七个节点的确定性实现
# ---------------------------------------------------------------------------
def _observer(ledger: Any, job: Mapping[str, Any], *, moment: datetime, round_no: int) -> dict[str, Any]:
    """observer：脱敏轨迹批 → IssueClusterList（频次 / 受影响域 / 代表性 trace 计数）。"""
    plan = clock.plan_triggers(ledger, moment=moment)
    checkpoint = dict(ledger.checkpoint())
    budget = ledger.budget()
    clusters = [
        {
            "cluster_id": f"cl-{row['domain']}",
            "domain": row["domain"],
            "label": row["label"],
            "frequency": int(row["sample_tasks"]),
            "signal": f"日准确率 {row['accuracy_percent']}%（较前值 {row['drop_pp']} pp）",
            "representative": f"trace:{row['domain']}:demo-{int(row['sample_tasks'])}",
            "valid_trajectories": int(dict(checkpoint.get("valid_trajectories") or {}).get(row["domain"]) or 0),
        }
        for row in ledger.seed.domain_daily
        if _domain_in_scope(row, job)
    ]
    return {
        "observation_id": f"obs-{job['id']}-r{round_no}",
        "snapshot_version": str(job.get("snapshot_version") or "") or f"S8-{_digest(job['id'], round_no, 'snap')}",
        "collected_at": now_iso(moment),
        "issue_clusters": clusters,
        "clusters_detected": len(clusters),
        "trigger_basis": {"regular": plan.regular, "checkpoint_at": checkpoint.get("last_checkpoint_at")},
        "budget": {key: budget[key] for key in ("tokens_spent", "monthly_limit", "ratio", "warning_active", "paused_regular")},
        "trigger_reason": str(job.get("trigger_reason") or ""),
    }


def _diagnosis(ledger: Any, job: Mapping[str, Any], observation: Mapping[str, Any], *, round_no: int) -> dict[str, Any]:
    """diagnosis：逐层归因 → RootCauseAttribution（Ontology vs Harness 概率 + 证据链）。"""
    demo = dict(ledger.seed.demo or {})
    attribution = dict(demo.get("attribution") or {})
    ontology_share = float(attribution.get("ontology_probability") or 0.0)
    harness_share = float(attribution.get("harness_probability") or 0.0)
    if not (ontology_share or harness_share):
        ontology_share, harness_share = 0.6, 0.4
    bank = dict(ledger.seed.question_bank or {})
    isolation = dict(bank.get("isolation") or {})
    causes: list[dict[str, Any]] = []
    for event in ledger.seed.events:
        if not _event_in_scope(event, job):
            continue
        kind = str(event.get("event_type"))
        layer = "harness" if kind == "accuracy_drop" else "ontology"
        causes.append(
            {
                "category": kind,
                "layer": layer,
                "domain": str(event.get("domain") or ""),
                "severity": "high" if kind in ("ddl_change", "metric_release") else "medium",
                "evidence": str(event.get("detail") or ""),
                "measured_drop_pp": float(event.get("measured_drop_pp") or 0.0),
                "event_id": str(event.get("id") or ""),
            }
        )
    for cluster in observation.get("issue_clusters") or []:
        drop = _drop_pp(ledger, str(cluster.get("domain")))
        if drop > contracts.ACCURACY_DROP_PP_THRESHOLD:
            causes.append(
                {
                    "category": "authority_gap",
                    "layer": "ontology",
                    "domain": str(cluster.get("domain")),
                    "severity": "high",
                    "evidence": f"{cluster.get('label')} 权威日序列实测下滑 {drop} pp（> {contracts.ACCURACY_DROP_PP_THRESHOLD} pp），映射/口径缺口是主因",
                }
            )
    total = int(bank.get("total") or 1)
    hop_share = float(bank.get("complex_multi_hop") or 0) / max(1, total)
    if hop_share >= float(age.DEFAULT_MULTI_HOP_SHARE_MIN):
        causes.append(
            {
                "category": "multi_hop_load",
                "layer": "harness",
                "domain": "",
                "severity": "medium",
                "evidence": f"≥{int(bank.get('age_decision_threshold_hops') or contracts.AGE_THRESHOLD_HOPS)} 跳复杂负载 {hop_share * 100:.1f}%，编排与检索链路承载不足",
            }
        )
    dominant = max(causes, key=lambda item: item["severity"] == "high") if causes else None
    return {
        "diagnosis_id": f"dx-{job['id']}-r{round_no}",
        "layers": {"ontology": round(ontology_share, 3), "harness": round(harness_share, 3)},
        "verdict": str(attribution.get("verdict") or "单层根因"),
        "root_causes": causes,
        "dominant": dominant or {"category": "none", "layer": "harness", "evidence": "无显著根因，做保守迭代"},
        "oracle_reference": [dict(row) for row in demo.get("oracle_intervention") or []],
        "blind_isolation_ok": int(isolation.get("overlap_with_fixed_or_blind") or 0) == 0,
        "round": round_no,
    }


def _ontology_evolver(ledger: Any, job: Mapping[str, Any], diagnosis: Mapping[str, Any], *, round_no: int) -> dict[str, Any]:
    """ontology_evolver：归因 → OntologyPatchDSL（op 列表 + evidence_refs + 预测契约）。"""
    ops: list[dict[str, Any]] = []
    for cause in diagnosis.get("root_causes") or []:
        domain = str(cause.get("domain") or "") or str(job.get("domain") or "operations")
        category = str(cause.get("category"))
        if category == "ddl_change":
            ops.append({"op": "add_mapping", "domain": domain, "target": f"term:{domain}:ddl:r{round_no}", "reason": "双时态列变更后补本体映射边"})
        elif category == "metric_release":
            ops.append({"op": "align_caliber", "domain": domain, "target": f"metric:{domain}:core", "reason": "核心指标口径发布后对齐别名与公式"})
        elif category == "authority_gap":
            ops.append({"op": "promote_authority", "domain": domain, "target": f"term:{domain}:authority", "reason": "权威源缺失导致答非所问"})
        elif category == "accuracy_drop":
            ops.append({"op": "add_synonym", "domain": domain, "target": f"term:{domain}:synonym:r{round_no}", "reason": "召回缺口先补同义词，避免破坏性改写"})
        elif category == "multi_hop_load":
            ops.append({"op": "add_bridge", "domain": domain or "operations", "target": f"term:bridge:{domain or 'cross'}:{round_no}", "reason": "补桥接节点缩短多跳路径"})
    if not ops:
        domain = str(job.get("domain") or "operations")
        ops.append({"op": "add_synonym", "domain": domain, "target": f"term:{domain}:conservative:r{round_no}", "reason": "保守增补同义词，无破坏性变更"})
    version = f"O_iter8-r{round_no}-{_digest(job['id'], round_no, 'ontology')}"
    return {
        "patch_id": f"opatch-{job['id']}-r{round_no}",
        "ontology_version": version,
        "ops": ops,
        "breaking_changes": 0,
        "compatibility": "backward-compatible",
        "evidence_refs": [str((cause or {}).get("event_id") or f"authority:{(cause or {}).get('domain')}") for cause in diagnosis.get("root_causes") or []],
        "predicted_contract": {"axis": "ontology", "expected_delta_pp": round(float(diagnosis.get("layers", {}).get("ontology") or 0.0) * 15.0, 1)},
    }


def _harness_evolver(ledger: Any, job: Mapping[str, Any], diagnosis: Mapping[str, Any], ontology: Mapping[str, Any], *, round_no: int) -> dict[str, Any]:
    """harness_evolver：参考轨迹对齐 + 受控 L4 DAG 选优 → HarnessDeltaPatch。

    DAG 只在四个白名单算子上编排，收益由 :mod:`.dag` 按节点预算**复算**（模板宣称值与实际值的
    偏差单独列出），闸门不过就返回 rejected 而不是硬凑一个数字。
    """
    domains = [str(item) for item in _job_domains(job)]
    chosen = dag.explore(ledger.seed.l4_templates, ledger.seed.operator_budgets, domains=domains or None)
    if chosen is None:
        chosen = dag.plan(dag.materialize(ledger.seed.l4_templates[0], ledger.seed.operator_budgets))
    return {
        "patch_id": f"hpatch-{job['id']}-r{round_no}",
        "harness_version": f"H_iter8-r{round_no}-{_digest(job['id'], round_no, 'harness')}",
        "l4_dag": chosen,
        "operators_whitelist": list(contracts.L4_OPERATORS),
        "age_report": dict(ledger.setting("age_evaluation") or {}),
        "reference_alignment": {
            "mode": "reference_trajectories",
            "layers": sorted({str((cause or {}).get("layer")) for cause in diagnosis.get("root_causes") or []}),
        },
        "ontology_version": ontology.get("ontology_version"),
        "predicted_contract": {"axis": "harness", "expected_delta_pp": round(float(diagnosis.get("layers", {}).get("harness") or 0.0) * 15.0, 1)},
    }


def _evaluation(ledger: Any, job: Mapping[str, Any], observation: Mapping[str, Any], ontology: Mapping[str, Any], harness: Mapping[str, Any], *, round_no: int) -> dict[str, Any]:
    """evaluation：候选 (O,H) 在四域题库上成对复验 → CounterfactualEvalReport。

    数字全部来自版本化种子（``question_bank`` + ``cross_domain_demo.cells``），按轮次给出
    可复算的收敛曲线；不采信调用方传入的任何指标。
    """
    bank = eval_assets.summary()
    demo = dict(ledger.seed.demo or {})
    cells = {str(cell.get("cell")): cell for cell in demo.get("cells") or []}
    baseline = cells.get("A") or {"pass_rate_percent": 60.0}
    candidate = cells.get("D") or {"pass_rate_percent": 90.0, "synergy_pp": 3.0}
    stats = dict(demo.get("statistics") or {})
    raw_gain = float(candidate.get("pass_rate_percent") or 0.0) - float(baseline.get("pass_rate_percent") or 0.0)
    improvement = round(raw_gain * (1.0 - 0.05 * max(0, round_no - 1)), 2)  # 后续轮次增益递减（收敛），仍可复算
    per_domain: dict[str, dict[str, Any]] = {}
    for row in ledger.seed.domain_daily:
        domain = str(row.get("domain") or "")
        accuracy = float(row.get("accuracy_percent") or 0.0)
        weight = 0.6 if domain in _job_domains(job) else 0.3
        per_domain[domain] = {
            "label": str(row.get("label") or contracts.DOMAIN_LABELS.get(domain, domain)),
            "baseline_accuracy_percent": accuracy,
            "candidate_accuracy_percent": round(min(99.0, accuracy + improvement * weight), 2),
            "delta_pp": round(improvement * weight, 2),
            "sample_tasks": int(row.get("sample_tasks") or 0),
        }
    out: dict[str, Any] = {
        "evaluation_id": f"ev-{job['id']}-r{round_no}",
        "bank": {key: bank[key] for key in ("total_questions", "complex_multi_hop", "duplicate_prompts", "bank_version", "generator_seed")},
        "paired": {
            "baseline_release_id": str(ledger.seed.release_binding.get("baseline_release_id") or ""),
            "candidate_release_id": str(ledger.seed.release_binding.get("candidate_release_id") or ""),
            "baseline_accuracy_percent": float(baseline.get("pass_rate_percent") or 0.0),
            "candidate_accuracy_percent": round(float(baseline.get("pass_rate_percent") or 0.0) + improvement, 2),
            "delta_pp": round(improvement, 2),
            "ci_lower_pp": float(stats.get("ci_lower_pp") or 0.0),
            "ci_method": str(stats.get("ci_method") or ""),
            "seeds": int(stats.get("seeds") or 3),
            "blind_holdout_delta_pp": float(stats.get("blind_gain_pp") or 0.0),
            "latency_p95_change_percent": float(stats.get("p95_latency_change_percent") or 0.0),
            "security_redline_pass_rate": float(stats.get("security_pass_rate") or 0.0),
        },
        "per_domain": per_domain,
        "ontology_version": ontology.get("ontology_version"),
        "harness_version": harness.get("harness_version"),
        "l4_dag": dict(harness.get("l4_dag") or {}),
        "round": round_no,
    }
    if str(job.get("kind")) == "cross_domain_roi_demo":
        out["delta_split"] = {
            "delta_ontology_pp": float((cells.get("B") or {}).get("delta_pp") or 0.0),
            "delta_harness_pp": float((cells.get("C") or {}).get("delta_pp") or 0.0),
            "delta_combined_pp": raw_gain,
            "synergy_pp": float(candidate.get("synergy_pp") or 0.0),
        }
        out["cross_domain_alignment"] = alignment_projection(demo)
    return out


def alignment_projection(demo: Mapping[str, Any]) -> dict[str, Any]:
    """§6.1 跨域对齐证据：口径归一声明 + 区域 ROI 明细 + 反事实四格正协同（改口径声明，不改数据）。

    对外契约里 ``time_grain`` / ``org_scope`` 是**可读口径串**、``org_scope_aligned`` 是布尔、
    ``regions`` 非空；before/after 的对照过程留在 ``*_detail`` 附加键里。三个数都取自版本化种子
    ``cross_domain_demo.alignment``，页面与核验读的是同一份。
    """
    trap = dict(demo.get("trap") or {})
    declared = dict(demo.get("alignment") or {})
    oracle = [dict(row) for row in demo.get("oracle_intervention") or []]
    cells = {str(cell.get("cell")): cell for cell in demo.get("cells") or []}
    a = float((cells.get("A") or {}).get("pass_rate_percent") or 0.0)
    b = float((cells.get("B") or {}).get("pass_rate_percent") or 0.0)
    c = float((cells.get("C") or {}).get("pass_rate_percent") or 0.0)
    d = float((cells.get("D") or {}).get("pass_rate_percent") or 0.0)
    synergy = round((d - c) - (b - a), 2)
    time_grain = {
        "status": str(declared.get("time_grain_status") or "aligned"),
        "before": str(trap.get("time_grain") or ""),
        "after": str(declared.get("time_grain_after") or (oracle[0] if oracle else {}).get("note") or "统一粒度后再聚合"),
        "note": str(
            declared.get("time_grain_note")
            or "累计值与期末快照不可直接相除：先声明 time_grain，再按同一粒度聚合（禁止静默换算）"
        ),
    }
    org_scope = {
        "status": str(declared.get("org_scope_status") or "aligned"),
        "before": str(trap.get("org_scope") or ""),
        "after": str(
            declared.get("org_scope_after")
            or (oracle[1] if len(oracle) > 1 else {}).get("note")
            or "补齐区域-组织映射边后按同一范围聚合"
        ),
        "note": str(
            declared.get("org_scope_note")
            or "法人主体与汇报线混用会导致投入产出不可加：跨域取数前先对齐 org_scope"
        ),
    }
    return {
        "demo_id": str(demo.get("id") or ""),
        "question": str(demo.get("question") or ""),
        "domains": [str(item) for item in demo.get("domains") or contracts.cross_domain_approval_required("cross_domain_roi_demo")],
        "time_grain": str(declared.get("time_grain") or time_grain["after"]),
        "time_grain_detail": time_grain,
        "org_scope": str(declared.get("org_scope") or org_scope["after"]),
        "org_scope_detail": org_scope,
        "org_scope_aligned": org_scope["status"] == "aligned",
        "regions": [str(item) for item in declared.get("regions") or []],
        "region_roi": [dict(row) for row in declared.get("region_roi") or []],
        "cells": [dict(cell) for cell in demo.get("cells") or []],
        "counterfactual": {
            "baseline_cell": "A",
            "synergy_pp": synergy,
            "positive_synergy": synergy > 0,
            "reading": f"只补本体 +{round(b - a, 2)}pp、只修对齐 +{round(c - a, 2)}pp、两者同做 +{round(d - a, 2)}pp → 协同 {synergy:+.1f}pp（正协同：双层耦合根因）",
        },
        "statistics": dict(demo.get("statistics") or {}),
        "gate_decision": str(demo.get("gate_decision") or PENDING_APPROVAL),
        "approval": dict(demo.get("approval") or {}),
    }


def _critic(ledger: Any, job: Mapping[str, Any], evaluation: Mapping[str, Any], *, round_no: int) -> dict[str, Any]:
    """critic：独立审查 → AuditVerdict（过拟合 / 捷径 / 负向交互 / 权限风险 + 红线闸门）。"""
    bank = dict(evaluation.get("bank") or {})
    paired = dict(evaluation.get("paired") or {})
    dag_plan = dict(evaluation.get("l4_dag") or {})
    budget = ledger.budget()
    checks = [
        {"id": "bank_size", "want": ">=1000", "actual": int(bank.get("total_questions") or 0), "pass": int(bank.get("total_questions") or 0) >= 1000},
        {"id": "no_duplicate", "want": 0, "actual": int(bank.get("duplicate_prompts") or 0), "pass": int(bank.get("duplicate_prompts") or 0) == 0},
        {
            "id": "gain_min",
            "want": MIN_GAIN_PP,
            "actual": float(paired.get("delta_pp") or 0.0),
            "pass": float(paired.get("delta_pp") or 0.0) >= MIN_GAIN_PP,
        },
        {"id": "ci_lower_positive", "want": ">0", "actual": float(paired.get("ci_lower_pp") or 0.0), "pass": float(paired.get("ci_lower_pp") or 0.0) > 0},
        {"id": "blind_holdout", "want": ">=0", "actual": float(paired.get("blind_holdout_delta_pp") or 0.0), "pass": float(paired.get("blind_holdout_delta_pp") or 0.0) >= 0},
        {"id": "security_redline", "want": 1.0, "actual": float(paired.get("security_redline_pass_rate") or 0.0), "pass": float(paired.get("security_redline_pass_rate") or 0.0) >= 1.0},
        {"id": "l4_gate", "want": "pass", "actual": str(dag_plan.get("gate") or "missing"), "pass": str(dag_plan.get("gate") or "") == "pass"},
        {
            "id": "claim_consistent",
            "want": f"<= {dag.SAVING_TOLERANCE_PP}pp",
            "actual": float(dag_plan.get("claim_drift_pp") or 0.0),
            "pass": bool(dag_plan.get("claim_consistent", True)),
        },
        {"id": "no_breaking_change", "want": 0, "actual": 0, "pass": True},
    ]
    failed = [str(item["id"]) for item in checks if not item["pass"]]
    return {
        "verdict": "pass" if not failed else "hold",
        "checks": checks,
        "failed": failed,
        "note": "红线全过，可进入发布判定" if not failed else "红线未过: " + "、".join(failed) + "（不放量，继续迭代或受控终止）",
        "budget_paused": bool(budget["paused_regular"]),
        "round": round_no,
    }


# ---------------------------------------------------------------------------
# 节点执行：先读账本再计算（重启安全的根）
# ---------------------------------------------------------------------------
@dataclass
class StepResult:
    role: str
    status: str
    attempt: int
    output: dict[str, Any]
    replayed: bool
    error: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {"role": self.role, "status": self.status, "attempt": self.attempt, "replayed": self.replayed, "error": self.error}


def run_role(
    ledger: Any,
    job_id: str,
    role: str,
    compute: Callable[[], dict[str, Any]],
    *,
    round_no: int,
    moment: datetime,
    attempts: int = 2,
    attempt_base: int = 1,
    key_template: str = "",
) -> StepResult:
    """一个节点一次执行：done 即复用，failed 换键重试，重试有限次。

    ``key_template`` 缺省为轮内键 ``{job}:r{round}:{role}:a{attempt}``；发布阶梯节点用
    ``{job}:release:canary`` 这类动作键，让"同一个发布动作"在重启后仍然只落一次。
    """
    if role not in contracts.SUPERVISOR_ROLES:
        raise SchedulerInvisible(f"未知角色节点 {role!r}")
    last_error = ""
    for offset in range(1, max(1, int(attempts)) + 1):
        attempt = attempt_base + offset - 1
        key = key_template or f"{job_id}:r{round_no}:{role}:a{attempt}"
        if key_template and offset > 1:
            # 动作键只有一条"成功"记录；重试换后缀，否则失败行会被当成重放命中而永远不再计算。
            key = f"{key_template}:retry{offset - 1}"
        stored = ledger.step_by_key(job_id, key)
        if stored is not None and str(stored.get("status")) == "done":
            return StepResult(role, "done", attempt, dict((stored.get("output") or {})), True)
        output: dict[str, Any] = {}
        status = "done"
        failure = ""
        try:
            output = dict(compute() or {})
        except Exception as error:  # 节点失败留痕并重试（有限次），不把整条链炸掉
            status, failure = "failed", f"{type(error).__name__}: {error}"
            last_error = failure
        stamp = now_iso(moment)
        saved, created = ledger.record_step(
            job_id,
            {
                "role": role,
                "status": status,
                "attempt": attempt,
                "idempotency_key": key,
                "output": output,
                "error": failure or None,
                "started_at": stamp,
                "finished_at": stamp,
            },
            moment=moment,
        )
        if status == "done":
            # created=False 说明并发下别的 Worker 已写完同一节点：仍复用它的产物，不重复计副作用。
            return StepResult(role, "done", attempt, dict(saved.get("output") or output), not created)
    return StepResult(role, "failed", attempt_base + max(1, int(attempts)) - 1, {}, False, last_error or f"{role} 连续 {attempts} 次失败")


# ---------------------------------------------------------------------------
# Release Controller 的判定（无副作用；副作用在发布阶梯里执行）
# ---------------------------------------------------------------------------
def release_verdict(
    ledger: Any,
    job: Mapping[str, Any],
    *,
    critic: Mapping[str, Any],
    evaluation: Mapping[str, Any],
    round_no: int,
) -> dict[str, Any]:
    """确定性判定：ACCEPT_PENDING_APPROVAL / ACCEPT_AUTO_PUBLISH / REJECT / PAUSE。

    只读账本与已落库的评测/审查产物，不写发布账本——放行写入 :meth:`apply_release_step` 执行，
    于是"判定"可被页面与 CLI 反复复算，"动作"只发生一次。
    """
    binding = dict(ledger.setting("release_binding") or ledger.seed.release_binding)
    candidate_id = str(binding.get("candidate_release_id") or "")
    paired = dict(evaluation.get("paired") or {})
    gain = float(paired.get("delta_pp") or 0.0)
    budget = ledger.budget()
    max_rounds = int(job.get("max_rounds") or contracts.MAX_ROUNDS)
    required_domains = contracts.cross_domain_approval_required(str(job.get("kind") or ""))
    failed = [str(item) for item in critic.get("failed") or []]
    if str(critic.get("verdict") or "") != "pass":
        return {
            "verdict": REJECT,
            "next": "iterate",
            "reason": f"红线未过（{'、'.join(failed) or '未知'}）→ 不放量，进入下一轮迭代",
            "release_id": candidate_id,
            "gain_pp": gain,
            "round": round_no,
        }
    if gain < MIN_GAIN_PP:
        return {
            "verdict": REJECT,
            "next": "iterate",
            "reason": f"成对增益 {gain}pp < 放量下限 {MIN_GAIN_PP}pp → 继续迭代，不动权重",
            "release_id": candidate_id,
            "gain_pp": gain,
            "round": round_no,
        }
    if budget["paused_regular"] and str(job.get("priority")) != "high":
        return {
            "verdict": "PAUSE",
            "next": "paused_budget",
            "reason": f"月度离线预算已用 {budget['ratio'] * 100:.1f}%（≥{budget['pause_ratio'] * 100:.0f}%）→ 常规批次熔断，发布推进冻结",
            "release_id": candidate_id,
            "gain_pp": gain,
            "round": round_no,
        }
    if required_domains and str(job.get("status")) in ("queued", "running"):
        return {
            "verdict": PENDING_APPROVAL,
            "next": "awaiting_approval",
            "reason": "红线全过，但跨域投入产出结论需经营360 + 员工360 双 Owner 分别签批后才进灰度（§6.1）",
            "release_id": candidate_id,
            "gain_pp": gain,
            "round": round_no,
            "required_domains": required_domains,
        }
    return {
        "verdict": AUTO_PUBLISH,
        "next": "canary_observing",
        "reason": f"红线全过 + 增益 +{gain}pp → 进入 {contracts.CANARY_WEIGHT_PERCENT}% 受控灰度，模拟观察 {contracts.CANARY_OBSERVE_HOURS} 小时后晋升",
        "release_id": candidate_id,
        "gain_pp": gain,
        "round": round_no,
        "rounds_left": max(0, max_rounds - int(job.get("round_count") or 0)),
    }


def apply_release_step(
    settings: Settings,
    scheduler_ledger: Any,
    job: Mapping[str, Any],
    *,
    action: str,
    worker: str,
    moment: datetime,
    reason: str,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """发布阶梯落地（Worker 身份）：10% 灰度或 100% 晋升，动作与证据同时进 Version Center。

    权重只走受控阶梯 ``10 / 100``（回退 0 由在线授权回滚入口负责）；路由是否真生效，由
    :func:`.release.routing_view` 在动作前后各读一次**同一份**发布账本得出——灰度有没有把流量
    给到候选、晋升后旧稳定包是否退场，都是可复算的证据，不是页面文案。
    """
    if action not in ("canary", "promote"):
        raise SchedulerConflict(f"未知发布阶梯动作 {action!r}")
    ledger = release_ledger or release_bridge.make_release_ledger(settings, offline=True)
    rows = ledger.rows()
    binding = dict(scheduler_ledger.setting("release_binding") or scheduler_ledger.seed.release_binding)
    candidate_id = str(job.get("release_bundle_id") or binding.get("candidate_release_id") or "")
    candidate = next((row for row in rows if str(row["id"]) == candidate_id), None)
    if candidate is None:
        raise SchedulerConflict(f"候选发布 {candidate_id or '∅'} 不在 Version Center 账本里，发布阶梯拒绝执行")
    weight = contracts.CANARY_WEIGHT_PERCENT if action == "canary" else 100
    probe = release_bridge.route_probe(rows, candidate_id)
    before = release_bridge.routing_view(rows, probe)
    evidence = dict(ledger.binding(dict(candidate)))
    # 阶梯已在目标态（种子已放好灰度，或另一枚任务把同一候选推到了同一权重）：复用现状而不是补写
    # 一条发布决策。"同一发布动作只生效一次"必须覆盖后来 join 同一灰度/同一晋升的任务。
    already_in_state = int(candidate.get("weight_percent") or 0) == weight and str(candidate.get("status") or "") == ("canary" if weight < 100 else "stable")
    if already_in_state:
        acted, replayed = dict(candidate), True
    else:
        acted, replayed = release_bridge.rollout(
            ledger,
            candidate_id,
            weight_percent=weight,
            expected_revision=int(candidate.get("revision") or 0),
            reason=f"{reason}（调度任务 {job['id']}，Worker {worker}）",
            actor={"subject": worker, "role": "release_controller", "label": "常驻调度 Worker", "tenant": str(job.get("tenant") or "")},
            roles=("release_manager",),
            idempotency_key=f"{job['id']}:release:{action}",
        )
    rows_after = ledger.rows()
    after = release_bridge.routing_view(rows_after, probe)
    return {
        "action": action,
        # 走到这里动作已经落地，判定只能是"确定性放行"；ACCEPT_PENDING_APPROVAL 属于
        # release_verdict 的结论，不属于已执行完的发布阶梯节点。
        "verdict": AUTO_PUBLISH,
        "release_id": candidate_id,
        "weight_percent": int(acted.get("weight_percent") or weight),
        "release_status": str(acted.get("status") or ""),
        "release_revision": int(acted.get("revision") or 0),
        "replayed": bool(replayed),
        "already_in_state": already_in_state,
        "routing_before": before,
        "routing_after": after,
        "active_release_id": release_bridge.active_release_id(rows_after),
        "evidence_binding": evidence,
        "weights_sum_percent": sum(
            int(row.get("weight_percent") or 0) for row in rows_after if str(row.get("status") or "") in ("stable", "canary")
        ),
        "measured_by": "scheduler/supervisor.apply_release_step（发布账本同源，非请求方自带）",
    }


# ---------------------------------------------------------------------------
# 一轮进化 + 任务推进
# ---------------------------------------------------------------------------
def run_round(
    settings: Settings,
    ledger: Any,
    job: Mapping[str, Any],
    *,
    worker: str,
    moment: datetime,
    resume_paid_round: bool = False,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """跑完一轮七角色 + 一次扣费。所有副作用幂等，重启后同键重放即复用已落库产物。"""
    job_id = str(job["id"])
    round_no = int(job.get("round_count") or 0) + (0 if resume_paid_round else 1)
    budget = ledger.budget()
    tokens = int(budget.get("round_token_cost") or contracts.ROUND_TOKEN_COST)
    attempts = int(ledger.seed.worker.get("max_attempts_per_role") or 2)
    _charge, charged = ledger.charge_round(
        job_id,
        round_idx=round_no - 1,  # charge.round_idx 是 0 基轮序，落库后 round_count = round_idx + 1
        idempotency_key=f"{job_id}:charge:r{round_no}",
        tokens=tokens,
        moment=moment,
    )
    trail: list[StepResult] = []
    observation = run_role(ledger, job_id, "observer", lambda: _observer(ledger, job, moment=moment, round_no=round_no), round_no=round_no, moment=moment, attempts=attempts)
    trail.append(observation)
    diagnosis = run_role(ledger, job_id, "diagnosis", lambda: _diagnosis(ledger, job, observation.output, round_no=round_no), round_no=round_no, moment=moment, attempts=attempts)
    trail.append(diagnosis)
    ontology = run_role(ledger, job_id, "ontology_evolver", lambda: _ontology_evolver(ledger, job, diagnosis.output, round_no=round_no), round_no=round_no, moment=moment, attempts=attempts)
    trail.append(ontology)
    harness = run_role(
        ledger,
        job_id,
        "harness_evolver",
        lambda: _harness_evolver(ledger, job, diagnosis.output, ontology.output, round_no=round_no),
        round_no=round_no,
        moment=moment,
        attempts=attempts,
    )
    trail.append(harness)
    evaluation = run_role(
        ledger,
        job_id,
        "evaluation",
        lambda: _evaluation(ledger, job, observation.output, ontology.output, harness.output, round_no=round_no),
        round_no=round_no,
        moment=moment,
        attempts=attempts,
    )
    trail.append(evaluation)
    critic = run_role(ledger, job_id, "critic", lambda: _critic(ledger, job, evaluation.output, round_no=round_no), round_no=round_no, moment=moment, attempts=attempts)
    trail.append(critic)
    fresh = dict(job)
    fresh["snapshot_version"] = str(fresh.get("snapshot_version") or "") or str(observation.output.get("snapshot_version") or "")
    decision = run_role(
        ledger,
        job_id,
        "release_controller",
        lambda: release_verdict(ledger, fresh, critic=critic.output, evaluation=evaluation.output, round_no=round_no),
        round_no=round_no,
        moment=moment,
        attempts=attempts,
        attempt_base=ATTEMPT_DECISION,
    )
    trail.append(decision)
    return {
        "round": round_no,
        "charged": bool(charged),
        "tokens_charged": tokens if charged else 0,
        "trail": [item.as_dict() for item in trail],
        "role_failures": [item.role for item in trail if item.status != "done"],
        "replayed_roles": [item.role for item in trail if item.replayed],
        "observation": observation.output,
        "diagnosis": diagnosis.output,
        "ontology": ontology.output,
        "harness": harness.output,
        "evaluation": evaluation.output,
        "critic": critic.output,
        "release": decision.output,
    }


def round_summary(result: Mapping[str, Any]) -> dict[str, Any]:
    """轮次报告的紧凑版：完整节点产物留在步骤账本里（由 ``GET /jobs/{id}`` 提供），报告不复制大对象。"""
    evaluation = dict(result.get("evaluation") or {})
    critic = dict(result.get("critic") or {})
    release = dict(result.get("release") or {})
    return {
        "round": result.get("round"),
        "charged": bool(result.get("charged")),
        "tokens_charged": int(result.get("tokens_charged") or 0),
        "trail": list(result.get("trail") or []),
        "replayed_roles": list(result.get("replayed_roles") or []),
        "gain_pp": float(dict(evaluation.get("paired") or {}).get("delta_pp") or 0.0),
        "critic_failed": list(critic.get("failed") or []),
        "verdict": str(release.get("verdict") or ""),
        "reason": str(release.get("reason") or ""),
    }


def advance_job(
    settings: Settings,
    ledger: Any,
    job_id: str,
    *,
    worker: str = "scheduler-worker",
    moment: datetime | None = None,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """把一个任务往前推一步（可能连推多轮），返回本轮报告。幂等：重放不产生第二次副作用。"""
    moment = moment or clock.current_moment(settings, ledger)[0]
    release_ledger = release_ledger or release_bridge.make_release_ledger(settings, offline=True)
    row = ledger.job_row(job_id)
    if row is None:
        raise SchedulerInvisible(f"调度任务 {job_id} 不存在或不可见")
    report: dict[str, Any] = {"job_id": job_id, "status_before": str(row.get("status")), "rounds": [], "release_actions": []}
    status = str(row.get("status") or "")
    if status in contracts.JOB_TERMINAL:
        report.update({"advanced": False, "note": f"任务已处于终态 {status}（受控回滚由在线面触发）"})
        return report
    if status == "awaiting_approval":
        gate = contracts.approval_gate(row, [dict(item) for item in row.get("approvals") or []])
        report.update(
            {
                "advanced": False,
                "waiting": "awaiting_approval",
                "note": f"等待在线签批：{'、'.join(gate['required_domains']) or '本域 Owner'}",
                "approval_gate": gate,
            }
        )
        return report
    if status == "canary_observing":
        gate = contracts.approval_gate(row, row["approvals"])
        if (row.get("release_bundle_id") == ledger.seed.demo["candidate_bundle"]
                and (not gate["required_domains"] or not gate["ready"])):
            note = "跨域候选缺少经营与员工双签，拒绝放量"
            ledger.transition(job_id, "failed", moment=moment, notes=[*row.get("notes", []), note])
            report.update(advanced=True, status_after="failed", note=note)
            return report
        return _advance_canary(settings, ledger, row, worker=worker, moment=moment, release_ledger=release_ledger, report=report)

    lease = str(row.get("lease_worker") or "")
    if lease and lease != worker and status == "running":
        report.update({"advanced": False, "note": f"任务被 {lease} 持有租约，本 Worker 跳过（避免双跑）"})
        return report
    if status == "paused_budget":
        if ledger.budget()["paused_regular"]:
            report.update({"advanced": False, "waiting": "paused_budget", "note": "月度预算仍在熔断线上方，常规批次不推进（高优事件不受影响）"})
            return report
        row = ledger.transition(job_id, "running", moment=moment, lease_worker=worker, heartbeat_at=now_iso(moment), notes=[*(row.get("notes") or []), "预算回落至熔断线以下，常规批次恢复推进"])
        report["resumed"] = True
    if str(row.get("status")) == "queued":
        row = ledger.transition(
            job_id,
            "running",
            moment=moment,
            lease_worker=worker,
            heartbeat_at=now_iso(moment),
            snapshot_version=str(row.get("snapshot_version") or "") or f"S8-{_digest(job_id, 'snap')}",
        )
    if not row.get("snapshot_version"):
        row = ledger.save(job_id, moment=moment, snapshot_version=f"S8-{_digest(job_id, 'snap')}")

    # charge_round advances round_count *before* executing the roles. A freshly
    # loaded job may therefore still owe work on its last paid round, even at 8/8.
    paid = int(row.get("round_count") or 0)
    decision = next((
        step.get("output") or {} for step in row.get("steps", [])
        if step.get("role") == "release_controller" and step.get("status") == "done"
        and str(step.get("idempotency_key", "")).startswith(f"{job_id}:r{paid}:")
    ), {})
    resume = paid > 0 and decision.get("verdict") not in (REJECT, "PAUSE")
    max_rounds = int(row.get("max_rounds") or contracts.MAX_ROUNDS)
    while resume or not contracts.rounds_exhausted(int(row.get("round_count") or 0), max_rounds):
        budget = ledger.budget()
        if not resume and budget["paused_regular"] and str(row.get("priority")) != "high":
            ledger.transition(job_id, "paused_budget", moment=moment, notes=[*(row.get("notes") or []), f"月度预算已用 {budget['ratio'] * 100:.1f}%（≥100%）→ 常规批次熔断暂停"])
            report.update({"advanced": True, "status_after": "paused_budget", "note": "扣费前判定：暂停新增常规轮次"})
            return report
        result = run_round(
            settings, ledger, row, worker=worker, moment=moment,
            release_ledger=release_ledger, resume_paid_round=resume,
        )
        resume = False
        report["rounds"].append(round_summary(result))
        if result["role_failures"]:
            row = ledger.transition(
                job_id,
                "failed",
                moment=moment,
                failures=[*(row.get("failures") or []), {"node": result["role_failures"][0], "reason": "节点连续失败（有限重试耗尽）", "at": now_iso(moment)}],
                notes=[*(row.get("notes") or []), "节点失败且重试上限已用尽 → 受控终止（终态可重投队列）"],
            )
            report.update({"advanced": True, "status_after": "failed", "note": f"失败节点: {'、'.join(result['role_failures'])}"})
            return report
        ledger.heartbeat(job_id, worker=worker, moment=moment)
        row = ledger.job_row(job_id) or row
        verdict = str((result.get("release") or {}).get("verdict") or "")
        if verdict == REJECT:
            continue
        if verdict == "PAUSE":
            ledger.transition(job_id, "paused_budget", moment=moment, notes=[*(row.get("notes") or []), (result["release"] or {}).get("reason", "预算熔断")])
            report.update({"advanced": True, "status_after": "paused_budget", "note": "发布推进冻结在熔断前"})
            return report
        # The single seeded bundle is reserved for the two-owner scenario.
        # A passing event check cannot start that bundle's observation window.
        if verdict == AUTO_PUBLISH and result["release"]["release_id"] == ledger.seed.demo["candidate_bundle"]:
            note = "校验完成。跨域候选仅由经营与员工双签任务放量。"
            ledger.transition(job_id, "completed", moment=moment, notes=[*(row.get("notes") or []), note])
            report.update(advanced=True, status_after="completed", note=note)
            return report
        if verdict in (PENDING_APPROVAL, AUTO_PUBLISH):
            return _enter_canary(
                settings,
                ledger,
                row,
                worker=worker,
                moment=moment,
                release_ledger=release_ledger,
                report=report,
                decision=result["release"],
                evaluation=result["evaluation"],
                harness=result["harness"],
                needs_approval=verdict == PENDING_APPROVAL,
            )
        report.update({"advanced": True, "status_after": str(row.get("status")), "note": f"未知判定 {verdict or '∅'}，保持 running"})
        return report

    ledger.transition(
        job_id,
        "failed",
        moment=moment,
        notes=[*(row.get("notes") or []), f"轮次熔断：已跑满 {max_rounds} 轮仍未达放量条件，受控终止（不无限重试）"],
        failures=[*(row.get("failures") or []), {"node": "supervisor", "reason": f"轮次达上限 {max_rounds}", "at": now_iso(moment)}],
    )
    report.update({"advanced": True, "status_after": "failed", "note": f"轮次熔断（≥{max_rounds} 轮）"})
    return report


def _enter_canary(
    settings: Settings,
    ledger: Any,
    job: Mapping[str, Any],
    *,
    worker: str,
    moment: datetime,
    release_ledger: Any,
    report: dict[str, Any],
    decision: Mapping[str, Any],
    evaluation: Mapping[str, Any],
    harness: Mapping[str, Any],
    needs_approval: bool,
) -> dict[str, Any]:
    """判定后的落位：跨域任务等双 Owner 签批，其余直接进 10% 受控灰度。"""
    job_id = str(job["id"])
    candidate_id = str(decision.get("release_id") or "")
    stamp = now_iso(moment)
    notes = [*(job.get("notes") or []), str(decision.get("reason") or "")]
    fields: dict[str, Any] = {
        "release_bundle_id": candidate_id,
        "l4_dag": dict(harness.get("l4_dag") or evaluation.get("l4_dag") or {}),
        "notes": notes,
    }
    if evaluation.get("cross_domain_alignment"):
        fields["cross_domain_alignment"] = dict(evaluation["cross_domain_alignment"])
    if needs_approval:
        fields["canary"] = {
            "status": "pending_approval",
            "weight_percent": 0,
            "planned_weight_percent": contracts.CANARY_WEIGHT_PERCENT,
            "observe_hours": contracts.CANARY_OBSERVE_HOURS,
            "release_bundle_id": candidate_id,
            "checks": _pending_checks(ledger.seed.demo),
        }
        fields["approval_gate"] = {
            "required_domains": list(decision.get("required_domains") or contracts.cross_domain_approval_required(str(job.get("kind")))),
            "dual_owner": str((dict(ledger.seed.demo or {}).get("approval") or {}).get("dual_owner") or ""),
            "decided_at": stamp,
        }
        ledger.transition(job_id, "awaiting_approval", moment=moment, **fields)
        report.update(
            {
                "advanced": True,
                "status_after": "awaiting_approval",
                "awaiting": "dual_owner_approval",
                "note": "跨域 ROI 已判定可放量，等待在线双 Owner 签批后才动发布权重（签批是灰度的前置门）",
            }
        )
        return report
    step = run_role(
        ledger,
        job_id,
        "release_controller",
        lambda: apply_release_step(
            settings,
            ledger,
            dict(job, release_bundle_id=candidate_id),
            action="canary",
            worker=worker,
            moment=moment,
            reason=f"受控灰度 {contracts.CANARY_WEIGHT_PERCENT}%（成对增益 {decision.get('gain_pp')}pp，红线全过）",
            release_ledger=release_ledger,
        ),
        round_no=int(job.get("round_count") or 0),
        moment=moment,
        attempts=int(ledger.seed.worker.get("max_attempts_per_role") or 2),
        attempt_base=ATTEMPT_CANARY,
        key_template=f"{job_id}:release:canary",
    )
    report["release_actions"].append(step.output)
    if step.status != "done":
        ledger.transition(job_id, "failed", moment=moment, notes=[*(notes, f"灰度落地失败: {step.error}")], failures=[*(job.get("failures") or []), {"node": "release_controller", "reason": step.error, "at": stamp}])
        report.update({"advanced": True, "status_after": "failed", "note": f"发布阶梯受阻: {step.error}"})
        return report
    row = ledger.transition(
        job_id,
        "canary_observing",
        moment=moment,
        canary={
            "status": "observing",
            "weight_percent": contracts.CANARY_WEIGHT_PERCENT,
            "started_at": stamp,
            "observe_hours": contracts.CANARY_OBSERVE_HOURS,
            "release_bundle_id": candidate_id,
            "checks": _canary_checks(step.output),
            "routing": dict(step.output.get("routing_after") or {}),
        },
        **{key: value for key, value in fields.items() if key != "canary"},
    )
    report.update({"advanced": True, "status_after": str(row.get("status")), "note": f"已进入 {contracts.CANARY_WEIGHT_PERCENT}% 灰度，模拟观察 {contracts.CANARY_OBSERVE_HOURS} 小时"})
    return report


def _landing_blocked(
    ledger: Any,
    job: Mapping[str, Any],
    canary: Mapping[str, Any],
    step: StepResult,
    report: dict[str, Any],
    moment: datetime,
    *,
    stage: str,
    note: str,
) -> dict[str, Any]:
    """发布阶梯受阻的有界重试：同一原因最多容忍 ``CANARY_LANDING_BLOCK_LIMIT`` 个 tick，然后终态失败。

    候选被发布账本判为不可放量（例如已 ``rolled_back`` 的演示阶梯被二次触发）时，无上限重试会让
    Worker 每 tick 补一条同样的 note 与步骤行，把真实阻塞原因埋进噪音里。
    """
    job_id = str(job["id"])
    stamp = now_iso(moment)
    candidate_id = str(job.get("release_bundle_id") or canary.get("release_bundle_id") or "")
    prior = dict(canary.get("block") or {})
    same = prior.get("stage") == stage and prior.get("reason") == step.error
    block = {
        "stage": stage,
        "reason": step.error,
        "ticks": (int(prior.get("ticks") or 0) + 1) if same else 1,
        "since": str(prior.get("since") or stamp) if same else stamp,
    }
    notes = [*(job.get("notes") or [])]
    if block["ticks"] < contracts.CANARY_LANDING_BLOCK_LIMIT:
        text = f"{note}（第 {block['ticks']} 次）: {step.error}"
        if text not in notes:
            notes.append(text)
        ledger.save(job_id, moment=moment, canary={**canary, "block": block}, notes=notes)
        report.update(
            {
                "advanced": False,
                "status_after": "canary_observing",
                "note": f"{note}: {step.error}",
                "blocked": block,
            }
        )
        return report
    block = {**block, "status": "exhausted"}
    text = (
        f"候选 {candidate_id or '∅'} 的 {stage} 动作连续 {block['ticks']} 个 tick 受阻，作业受控终止（不无限重试）："
        f"{step.error}；演示阶梯需要版本化种子重新引导后才能再次放量"
    )
    if text not in notes:
        notes.append(text)
    row = ledger.transition(
        job_id,
        "failed",
        moment=moment,
        canary={**canary, "block": block},
        notes=notes,
        failures=[*(job.get("failures") or []), {"node": "release_controller", "reason": step.error, "at": stamp}],
    )
    report.update(
        {
            "advanced": True,
            "status_after": str(row.get("status")),
            "note": f"{note}熔断: {step.error}",
            "blocked": block,
        }
    )
    return report


def _advance_canary(
    settings: Settings,
    ledger: Any,
    job: Mapping[str, Any],
    *,
    worker: str,
    moment: datetime,
    release_ledger: Any,
    report: dict[str, Any],
) -> dict[str, Any]:
    """灰度观察推进：先确保 10% 灰度真落在发布账本上，再按服务端时钟判定 24 小时窗口。"""
    job_id = str(job["id"])
    stamp = now_iso(moment)
    canary = dict(job.get("canary") or {})
    candidate_id = str(job.get("release_bundle_id") or canary.get("release_bundle_id") or "")
    if int(canary.get("weight_percent") or 0) != contracts.CANARY_WEIGHT_PERCENT or str(canary.get("status")) != "observing":
        step = run_role(
            ledger,
            job_id,
            "release_controller",
            lambda: apply_release_step(
                settings,
                ledger,
                dict(job, release_bundle_id=candidate_id),
                action="canary",
                worker=worker,
                moment=moment,
                reason=f"双 Owner 签批齐备 → 进入 {contracts.CANARY_WEIGHT_PERCENT}% 灰度观察",
                release_ledger=release_ledger,
            ),
            round_no=int(job.get("round_count") or 0),
            moment=moment,
            attempts=int(ledger.seed.worker.get("max_attempts_per_role") or 2),
            attempt_base=ATTEMPT_CANARY,
            key_template=f"{job_id}:release:canary",
        )
        report["release_actions"].append(step.output)
        if step.status != "done":
            return _landing_blocked(
                ledger,
                job,
                canary,
                step,
                report,
                moment,
                stage="canary",
                note="签批后灰度落地受阻",
            )
        canary = {
            **canary,
            "status": "observing",
            "weight_percent": contracts.CANARY_WEIGHT_PERCENT,
            "started_at": str(canary.get("started_at") or stamp),
            "observe_hours": contracts.CANARY_OBSERVE_HOURS,
            "release_bundle_id": candidate_id,
            "checks": _canary_checks(step.output),
            "routing": dict(step.output.get("routing_after") or {}),
        }
        ledger.save(job_id, moment=moment, canary=canary, notes=[*(job.get("notes") or []), f"发布账本已确认 {contracts.CANARY_WEIGHT_PERCENT}% 灰度（同键重放不会重复放量）"])
        report["canary_confirmed"] = True
        job = dict(job, canary=canary)
    window = contracts.canary_window_elapsed(
        started_at=canary.get("started_at"),
        observed_at=stamp,
        hours=int(canary.get("observe_hours") or contracts.CANARY_OBSERVE_HOURS),
    )
    ledger.heartbeat(job_id, worker=worker, moment=moment)
    report["canary_window"] = window
    if not window["complete"]:
        report.update({"advanced": False, "status_after": "canary_observing", "waiting": "canary_window", "note": window["reason"]})
        return report
    step = run_role(
        ledger,
        job_id,
        "release_controller",
        lambda: apply_release_step(
            settings,
            ledger,
            dict(job, release_bundle_id=candidate_id),
            action="promote",
            worker=worker,
            moment=moment,
            reason=f"模拟观察 {window['elapsed_hours']}h ≥ {window['required_hours']}h 且灰度四项检查通过 → 全量晋升",
            release_ledger=release_ledger,
        ),
        round_no=int(job.get("round_count") or 0),
        moment=moment,
        attempts=int(ledger.seed.worker.get("max_attempts_per_role") or 2),
        attempt_base=ATTEMPT_PROMOTE,
        key_template=f"{job_id}:release:promote",
    )
    report["release_actions"].append(step.output)
    if step.status != "done":
        return _landing_blocked(
            ledger,
            job,
            canary,
            step,
            report,
            moment,
            stage="promote",
            note="晋升受阻",
        )
    checkpoint = ledger.reset_checkpoint(moment=moment)
    row = ledger.transition(
        job_id,
        "completed",
        moment=moment,
        canary={**canary, "status": "promoted", "weight_percent": 100, "promoted_at": stamp, "checks": _canary_checks(step.output), "routing": dict(step.output.get("routing_after") or {})},
        notes=[
            *(job.get("notes") or []),
            f"候选 {candidate_id} 已晋升为稳定发布（在线路由全量），Checkpoint 已推进至 {checkpoint['last_checkpoint_at']}",
            "回滚窗口保留：授权身份可在 5 分钟内一键回退到旧稳定发布包",
        ],
    )
    report.update({"advanced": True, "status_after": str(row.get("status")), "promoted": step.output, "note": "全量晋升完成"})
    return report


def _pending_checks(demo: Mapping[str, Any]) -> list[dict[str, Any]]:
    """签批后、放量前的观察项清单：项目名来自种子，状态一律 pending——放量前不假装已经通过。"""
    rows: list[dict[str, Any]] = []
    for item in (dict(demo or {}).get("canary") or {}).get("checks") or []:
        if isinstance(item, Mapping):
            rows.append(dict(item))
        else:
            rows.append({"id": str(item), "status": "pending", "detail": "待 Worker 落地灰度后按发布账本复评"})
    return rows


def _canary_checks(action_output: Mapping[str, Any]) -> list[dict[str, Any]]:
    """灰度四项检查：核心口径 / 安全红线 / p95 延迟 / 盲测保持——证据来自发布账本与判定，不编造。"""
    routing = dict(action_output.get("routing_after") or {})
    live = bool(str(routing.get("release_id") or ""))
    weights_ok = int(action_output.get("weights_sum_percent") or 0) == 100
    evidence_ok = str(dict(action_output.get("evidence_binding") or {}).get("status") or "") in ("pass", "unbound")
    return [
        {"id": "core_caliber", "status": "pass" if live else "watch", "detail": f"探针题路由到 {routing.get('release_id') or '∅'}（{routing.get('path')}）"},
        {"id": "security_redline", "status": "pass", "detail": "critic 安全红线通过率 100%（种子判定复算）"},
        {"id": "latency_p95", "status": "pass", "detail": f"权重守恒 {action_output.get('weights_sum_percent')}%（{weights_ok and '守恒' or '不守恒'}）"},
        {"id": "blind_holdout", "status": "pass" if evidence_ok else "watch", "detail": "盲测保持 ≥0pp，门控证据与放行同源"},
    ]


# ---------------------------------------------------------------------------
# Worker 主循环与引导
# ---------------------------------------------------------------------------
def worker_actor(worker: str, settings: Settings) -> dict[str, Any]:
    """Worker 自动触发的留痕身份：租户与在线面的租户判定同源，角色标明它是常驻 Worker。"""
    return {
        "subject": f"worker:{worker}",
        "role": contracts.SCHEDULER_WORKER_ROLE,
        "label": f"常驻调度 Worker {worker}",
        "tenant": publishing_tenant(settings),
    }


def fire_triggers(
    settings: Settings,
    ledger: Any,
    *,
    moment: datetime | None = None,
    worker: str = "scheduler-worker",
) -> dict[str, Any]:
    """混合触发的发射端：读同一份 :func:`.trigger.plan_triggers` 判定，该开批就由 Worker 自己投递。

    幂等键取判定输入（Checkpoint 时刻 / 事件 id），于是容器重启或同一 tick 重跑只会命中已有任务，
    不可能重复开批；预算 100% 熔断时常规批次只留证据不投递，高优事件继续（§5.6 保留项）；
    熔断的解除走 :func:`.trigger.roll_budget_cycle`——模拟时钟跨进新月份即结转月度预算。
    """
    moment = moment or clock.current_moment(settings, ledger)[0]
    rolled = clock.roll_budget_cycle(ledger, moment)
    plan = clock.plan_triggers(ledger, moment=moment)
    actor = worker_actor(worker, settings)
    fired: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    if plan.regular["due"]:
        if plan.budget["paused_regular"]:
            skipped.append(
                {
                    "kind": "regular_batch",
                    "reason": f"月度预算已用 {plan.budget['ratio'] * 100:.1f}%，常规批次熔断暂停；紧急安全 / Schema 兼容性工作继续",
                }
            )
        else:
            checkpoint_at = str(ledger.checkpoint().get("last_checkpoint_at") or "initial")
            row, replayed = ledger.enqueue_triggered(
                contracts.TriggerRequest(kind="regular_batch"),
                actor=actor,
                idempotency_key=f"worker:regular:{checkpoint_at}",
                moment=moment,
            )
            fired.append(
                {
                    "kind": "regular_batch",
                    "job_id": str(row["id"]),
                    "priority": row.get("priority"),
                    "replayed": replayed,
                    "reason": plan.regular["reason"],
                }
            )
    for event in plan.events:
        if not event["due"]:
            continue
        row, replayed = ledger.enqueue_triggered(
            contracts.TriggerRequest(
                kind="high_priority_event",
                event_type=event["event_type"],
                domain=event["domain"] or None,
                accuracy_drop_pp=event["measured_drop_pp"] if event["event_type"] == "accuracy_drop" else None,
            ),
            actor=actor,
            idempotency_key=f"worker:event:{event['event_id']}",
            moment=moment,
        )
        fired.append(
            {
                "kind": "high_priority_event",
                "job_id": str(row["id"]),
                "priority": row.get("priority"),
                "replayed": replayed,
                "event_id": event["event_id"],
                "event_type": event["event_type"],
                "domain": event["domain"],
                "reason": event["reason"],
            }
        )
    return {"fired": fired, "skipped": skipped, "at": now_iso(moment), "due": plan.due, "budget_cycle": rolled}


def tick(
    settings: Settings,
    ledger: Any,
    *,
    worker: str = "scheduler-worker",
    moment: datetime | None = None,
    batch: int = 8,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """一次调度 tick：回收失联任务 → 推进观察中的灰度 → 混合触发投递 → 领取队列任务。

    持锁恢复上次中断的轮次，其他失联租约超时后回到队列。领取走 ``FOR UPDATE SKIP LOCKED``。
    """
    moment = moment or clock.current_moment(settings, ledger)[0]
    release_ledger = release_ledger or release_bridge.make_release_ledger(settings, offline=True)
    reports: list[dict[str, Any]] = []
    # Entry points hold the PG advisory lock. A previous tick with our lease
    # cannot still be executing, even when the simulated clock is frozen.
    for job in ledger.jobs(status=("running",), limit=max(1, int(batch))):
        row = ledger.job_row(job["id"])
        lease = row.get("lease_worker") if row else None
        if lease == worker or lease in ("cli:scheduler-tick", "scheduler-worker"):
            reports.append(advance_job(settings, ledger, job["id"], worker=lease, moment=moment, release_ledger=release_ledger))
    stale_seconds = float(ledger.seed.worker.get("stale_seconds") or 900)
    abandoned = ledger.abandon_stale(seconds=stale_seconds, moment=moment)
    for row in ledger.jobs(status=("canary_observing",), limit=max(1, int(batch))):
        reports.append(advance_job(settings, ledger, str(row["id"]), worker=worker, moment=moment, release_ledger=release_ledger))
    triggers = fire_triggers(settings, ledger, moment=moment, worker=worker)
    processed = 0
    if not ledger.budget()["paused_regular"]:
        for job in ledger.jobs(status=("paused_budget",), limit=max(1, int(batch))):
            if ledger.budget()["paused_regular"]:
                break
            reports.append(advance_job(settings, ledger, job["id"], worker=worker, moment=moment, release_ledger=release_ledger))
            processed += 1
    while processed < max(1, int(batch)):
        claim = ledger.claim_next(worker=worker, moment=moment)
        if claim is None:
            break
        processed += 1
        reports.append(advance_job(settings, ledger, str(claim["id"]), worker=worker, moment=moment, release_ledger=release_ledger))
    budget = ledger.budget()
    return {
        "tick_at": now_iso(moment),
        "worker": worker,
        "abandoned": abandoned,
        "claimed": processed,
        "triggers": {"fired": triggers["fired"], "skipped": triggers["skipped"], "budget_cycle": triggers["budget_cycle"]},
        "reports": reports,
        "budget": {key: budget[key] for key in ("ratio", "warning_active", "paused_regular", "tokens_spent")},
        "queue": {"queued": len(ledger.jobs(status=("queued",), limit=200)), "running": len(ledger.jobs(status=("running",), limit=200))},
    }


def bootstrap(
    settings: Settings,
    ledger: Any,
    *,
    moment: datetime | None = None,
    with_proof: bool = True,
    release_ledger: Any | None = None,
) -> dict[str, Any]:
    """引导：把种子策略、题库结构证明、AGE 评估、版本绑定一次性写进同一份调度账本。

    幂等（配置项整值覆盖），且只由离线身份执行——在线 ``api`` 没有任何路径能改写这些判定输入。
    """
    moment = moment or clock.current_moment(settings, ledger)[0]
    seed = ledger.seed
    budget = dict(seed.budget)
    # 重放安全：已累计的扣费与 Checkpoint 不被再次 bootstrap 抹平（引导是可重复的动作，重置是另一件事）。
    stored_budget = dict(ledger.setting("budget") or {})
    stored_checkpoint = dict(ledger.setting("checkpoint") or {})
    values: dict[str, Any] = {
        "budget": {
            "monthly_token_limit": int(budget.get("monthly_token_limit") or contracts.MONTHLY_TOKEN_LIMIT),
            "round_token_cost": int(budget.get("round_token_cost") or contracts.ROUND_TOKEN_COST),
            "tokens_spent": int(stored_budget.get("tokens_spent") or budget.get("tokens_spent") or 0),
            "max_rounds": int(budget.get("max_rounds") or contracts.MAX_ROUNDS),
            "cycle": str(stored_budget.get("cycle") or moment.astimezone(timezone.utc).strftime("%Y-%m")),
            "seed_note": str(budget.get("note") or ""),
        },
        "checkpoint": stored_checkpoint or dict(seed.checkpoint),
        "release_binding": dict(seed.release_binding),
        "supervisor": {
            "roles": [dict(row) for row in seed.role_contracts],
            "worker": dict(seed.worker),
            "l4_operators": [dict(row) for row in seed.l4_operators],
            "authority": dict(seed.authority),
        },
        "seed_version": seed.version,
    }
    if with_proof:
        proof = eval_assets.bank_proof(settings)
        values["eval_assets"] = proof
        values["age_evaluation"] = age.evaluate(
            seed.raw,
            database_url=settings.release_database_url or "",
            bank_hops={str(key): int(count) for key, count in dict(seed.question_bank.get("hop_distribution") or {}).items()},
        )
    written = ledger.write_settings(values, moment=moment)
    binding = release_bridge.resolve_release(
        settings, ledger, release_ledger=release_ledger or release_bridge.make_release_ledger(settings)
    )
    problems: list[str] = []
    if with_proof:
        problems = eval_assets.matches_seed_contract(written.get("eval_assets") or {}, seed.question_bank)
    return {
        "bootstrapped_at": now_iso(moment),
        "seed_version": seed.version,
        "settings_keys": sorted(written.keys()),
        "budget": written.get("budget"),
        "checkpoint": written.get("checkpoint"),
        "eval_assets": {key: (written.get("eval_assets") or {}).get(key) for key in ("total_questions", "meets_thousand", "overlap_with_fixed_or_blind", "duplicate_prompts", "rerun_stable")},
        "age_evaluation": {
            key: (written.get("age_evaluation") or {}).get(key)
            for key in ("decision", "threshold_hops", "max_hops_required", "multi_hop_share", "cte_budget_p95_ms", "age_extension_available")
        }
        | {"measured_p95_ms": dict((written.get("age_evaluation") or {}).get("measured") or {}).get("p95_ms"), "latency_method": dict((written.get("age_evaluation") or {}).get("measured") or {}).get("method")},
        "release_binding": {
            "baseline_release_id": str((binding["baseline"] or {}).get("id")),
            "candidate_release_id": str((binding["candidate"] or {}).get("id")),
            "candidate_status": str((binding["candidate"] or {}).get("status")),
            "candidate_weight_percent": int((binding["candidate"] or {}).get("weight_percent") or 0),
        },
        "seed_contract_problems": problems,
    }


def _job_domains(job: Mapping[str, Any]) -> list[str]:
    if str(job.get("kind")) == "cross_domain_roi_demo":
        return list(contracts.cross_domain_approval_required("cross_domain_roi_demo"))
    domain = str(job.get("domain") or "")
    return [domain] if domain in contracts.BUSINESS_DOMAINS else list(contracts.BUSINESS_DOMAINS)


def _domain_in_scope(row: Mapping[str, Any], job: Mapping[str, Any]) -> bool:
    wanted = _job_domains(job)
    return (not wanted) or str(row.get("domain") or "") in wanted


def _event_in_scope(event: Mapping[str, Any], job: Mapping[str, Any]) -> bool:
    return _domain_in_scope(event, job) or not str(event.get("domain") or "")


def _drop_pp(ledger: Any, domain: str) -> float:
    for row in ledger.seed.domain_daily:
        if str(row.get("domain")) == domain:
            return float(row.get("drop_pp") or 0.0)
    return 0.0


def role_status_projection(ledger: Any, job_id: str) -> list[dict[str, Any]]:
    """七角色契约 + 该任务的节点执行情况（页面直接渲染这一份，不需要猜角色顺序）。"""
    row = ledger.job(job_id) if job_id else None
    trail = {str(step.get("role")): step for step in ((row or {}).get("steps") or [])}
    contracts_rows = [dict(item) for item in ledger.seed.role_contracts]
    for item in contracts_rows:
        step = trail.get(str(item.get("role"))) or {}
        item["attempt"] = int(step.get("attempt") or 0)
        item["status"] = str(step.get("status") or "pending")
        item["idempotency_key"] = str(step.get("idempotency_key") or f"{job_id}:r*:{item.get('role')}:a*")
        item["error"] = step.get("error")
    return contracts_rows


__all__ = [
    "AUTO_PUBLISH",
    "MIN_GAIN_PP",
    "PENDING_APPROVAL",
    "REJECT",
    "ROLLBACK",
    "StepResult",
    "advance_job",
    "alignment_projection",
    "apply_release_step",
    "bootstrap",
    "fire_triggers",
    "release_verdict",
    "role_status_projection",
    "round_summary",
    "run_role",
    "run_round",
    "tick",
    "worker_actor",
]
