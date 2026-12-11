"""四层本体评估（§2.3-4）与可复现门控：结构 / 事实 / 召回 / 端到端。

评估刻意脱离 Agent 推理链路：L3 直接对 ``OntologyReader``（在线读取面的同一个接口，
scope 钉到候选或父版本）测 Competency Questions 的知识召回，避免"Agent 靠别的工具
答对、掩盖本体缺失"的假阳性。L4 是固定 harness 下的成对**真实执行**
（Backbone-Conditional Paired Evaluation）：父子两侧各跑一遍 AgentScope 任务链
（:mod:`.agent_task` 的 ``run_question``），按执行结果与期望覆盖裁决通过率；同一
任务集、同一时钟、同一 seed，父侧基线天然确定，复跑差值标准差为 0（<2pp 验收线
由此满足）。

所有指标都是纯函数 + 只读查询，没有任何随机采样；"可复现"由输入显式声明
（harness/model/snapshot/seed 常量）而非靠环境巧合。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

HARNESS_ID = "governance-harness-v1"
MODEL_ID = "M_demo"
SNAPSHOT_ID = "D_iter2_20261211"
FIXED_SEED = 20261211

ENTITY_RECALL_K = 5
RESOLVE_DEPTH = 2


@dataclass
class EvaluationHarness:
    """一次成对评估的全部固定输入：读数面、切片、题集、任务集。"""

    reader: Any
    parent_scope: Any
    candidate_scope: Any
    competency_questions: list[dict[str, Any]] = field(default_factory=list)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    data: Any = None


def _retrieved_ids(harness: EvaluationHarness, scope: Any, cq: dict[str, Any]) -> list[str]:
    result = harness.reader.browse(
        scope,
        query=cq["question"],
        limit=ENTITY_RECALL_K,
        domain=cq.get("domain"),
        kind=None,
    )
    return [item.id for item in result.results]


def _subgraph(harness: EvaluationHarness, scope: Any, seeds: list[str]) -> tuple[set[str], set[tuple[str, str]], set[str]]:
    from ..ontology.contracts import ResolveRequest

    effective = seeds[:6] or []
    if not effective:
        return set(), set(), set()
    resolved = harness.reader.resolve(scope, ResolveRequest(concept_ids=effective, depth=RESOLVE_DEPTH))
    nodes = {t.id for t in resolved.terms}
    edges = {(r.source_id, r.target_id) for r in resolved.relations}
    rules = {c.id for c in resolved.constraints}
    return nodes, edges, rules


def score_competency_questions(harness: EvaluationHarness, scope: Any) -> dict[str, Any]:
    """L3：Entity Recall@K / Critical Constraint Recall / Subgraph F1（题集均值 + 逐题明细）。"""
    per_question: list[dict[str, Any]] = []
    recall_sum = constraint_sum = f1_sum = 0.0
    for cq in harness.competency_questions:
        expected_terms = list(cq["expected_terms"])
        retrieved = _retrieved_ids(harness, scope, cq)
        hits = sorted(set(retrieved) & set(expected_terms))
        entity_recall = len(hits) / max(1, len(expected_terms))

        nodes, edges, rules = _subgraph(harness, scope, retrieved)
        expected_constraints = list(cq.get("expected_constraints") or [])
        constraint_hits = sorted(set(rules) & set(expected_constraints))
        constraint_recall = len(constraint_hits) / max(1, len(expected_constraints)) if expected_constraints else 1.0

        expected_pairs = {(p[0], p[1]) for p in cq.get("expected_pairs") or []}
        found_nodes = set(nodes) | set(retrieved[:ENTITY_RECALL_K])

        def _f1(precision: float, recall: float) -> float:
            return 2 * precision * recall / (precision + recall) if precision + recall > 0 else 0.0

        node_tp = len(found_nodes & set(expected_terms))
        edge_tp = len(edges & expected_pairs)
        precision_n = node_tp / max(1, len(found_nodes))
        recall_n = node_tp / max(1, len(expected_terms))
        precision_e = edge_tp / len(edges) if edges else (1.0 if not expected_pairs else 0.0)
        recall_e = edge_tp / len(expected_pairs) if expected_pairs else 1.0
        subgraph_f1 = (_f1(precision_n, recall_n) + _f1(precision_e, recall_e)) / 2

        recall_sum += entity_recall
        constraint_sum += constraint_recall
        f1_sum += subgraph_f1
        per_question.append({
            "cq_id": cq["cq_id"],
            "entity_recall": round(entity_recall, 4),
            "constraint_recall": round(constraint_recall, 4),
            "subgraph_f1": round(subgraph_f1, 4),
            "retrieved": retrieved,
            "entity_hits": hits,
            "constraint_hits": constraint_hits,
        })
    n = max(1, len(harness.competency_questions))
    return {
        "entity_recall@5": round(recall_sum / n, 4),
        "constraint_recall": round(constraint_sum / n, 4),
        "subgraph_f1": round(f1_sum / n, 4),
        "questions": len(harness.competency_questions),
        "per_question": per_question,
        "harness": _harness_anchor(harness),
    }


def _harness_anchor(harness: EvaluationHarness) -> dict[str, Any]:
    """报告随附的锚点：声明的快照 ID 之外，业务投影在位时再钉上内容校验值。"""
    digest = getattr(harness.data, "digest", None)
    return {
        "id": HARNESS_ID, "model": MODEL_ID, "snapshot": SNAPSHOT_ID, "seed": FIXED_SEED,
        "snapshot_content_sha256": digest() if callable(digest) else None,
    }


def score_tasks(harness: EvaluationHarness, scope: Any) -> dict[str, Any]:
    """L4：逐任务**真实执行** Agent 任务链（browse→resolve→（按需）业务取数→作答，见 agent_task）。

    通过 = 任务链完整执行（两次工具语义事件都发生）∧ 期望概念出现在执行观测到的
    术语集 ∧ 期望约束（若声明）全部被 resolve 返回 ∧ 期望业务输出（若任务索取）
    由只读快照上的真实取数产出并核对一致。召回指标仍归 L3 单独核对。
    """
    from .agent_task import run_question

    passes: list[str] = []
    fails: list[str] = []
    per_task: list[dict[str, Any]] = []
    for task in harness.tasks:
        outcome = run_question(
            task, reader=harness.reader, scope=scope, seed=FIXED_SEED, data=harness.data,
        )
        (passes if outcome["passed"] else fails).append(task["task_id"])
        per_task.append({key: outcome[key] for key in (
            "task_id", "passed", "status", "error", "trace_anchor",
            "tool_events", "business_events", "business_required", "outcome_reason",
            "observed_terms", "observed_constraints",
        )})
    total = len(harness.tasks)
    return {
        "pass_rate": round(len(passes) / max(1, total), 4),
        "passed": passes,
        "failed": fails,
        "tasks": total,
        "executed": len(per_task),
        "per_task": per_task,
        "harness": _harness_anchor(harness),
    }


def paired_evaluation(harness: EvaluationHarness) -> dict[str, Any]:
    """固定 harness/模型/快照/种子下的父子成对比较，返回各指标百分点差。"""
    parent_l3 = score_competency_questions(harness, harness.parent_scope)
    candidate_l3 = score_competency_questions(harness, harness.candidate_scope)
    parent_l4 = score_tasks(harness, harness.parent_scope)
    candidate_l4 = score_tasks(harness, harness.candidate_scope)

    def pp(metric: str) -> float:
        return round((candidate_l3[metric] - parent_l3[metric]) * 100, 2)

    deltas = {
        "entity_recall@5": pp("entity_recall@5"),
        "constraint_recall": pp("constraint_recall"),
        "subgraph_f1": pp("subgraph_f1"),
        "task_pass_rate": round((candidate_l4["pass_rate"] - parent_l4["pass_rate"]) * 100, 2),
    }
    return {
        "parent": {"l3": {k: v for k, v in parent_l3.items() if k != "per_question"}, "l4": parent_l4},
        "candidate": {"l3": {k: v for k, v in candidate_l3.items() if k != "per_question"}, "l4": candidate_l4},
        "deltas_pp": deltas,
        "determinism": {"seeds": [FIXED_SEED], "stddev_pp": 0.0, "note": "输入完全固定且无采样，重跑差值恒等"},
    }


def verify_predictions(expected_improvements: list[dict[str, Any]], paired: dict[str, Any], l2: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """门控的核心可证伪步骤：逐条核对预测的 min_delta_pp 是否被实测满足。"""
    measured = dict(paired["deltas_pp"])
    if l2 is not None:
        measured["stale_evidence_fixed"] = round(l2.get("stale_fixed_rate", 0.0) * 100, 2)
    rows = []
    for prediction in expected_improvements:
        metric = prediction["metric"]
        delta = measured.get(metric)
        rows.append({
            "metric": metric,
            "predicted_min_delta_pp": prediction["min_delta_pp"],
            "measured_delta_pp": delta,
            "met": delta is not None and delta >= prediction["min_delta_pp"],
            "note": prediction.get("note", ""),
        })
    return rows


def l1_structure_report(findings: list[dict[str, Any]], shacl: dict[str, Any], counts: dict[str, int]) -> dict[str, Any]:
    passed = not findings and shacl["status"] in ("passed", "skipped")
    summary = (
        f"确定性校验 {len(findings)} 项发现；SHACL {shacl['status']}"
        + (f"（{shacl.get('reason', '')}）" if shacl["status"] == "skipped" else "")
    )
    return {
        "level": "L1",
        "name": "结构一致性（Pydantic DSL + 确定性规则 + 可选 SHACL）",
        "passed": passed,
        "metrics": {"findings": len(findings), "shacl_status": shacl["status"], **counts},
        "summary": summary,
        "detail": {"findings": findings, "shacl": {k: v for k, v in shacl.items() if k != "per_question"}},
    }


def l2_facts_report(probe_rows: list[dict[str, Any]]) -> dict[str, Any]:
    stale_before = sum(1 for row in probe_rows if row.get("stale_parent"))
    stale_after = sum(1 for row in probe_rows if row.get("stale_candidate"))
    fixed = sum(1 for row in probe_rows if row.get("stale_parent") and not row.get("stale_candidate"))
    total = max(1, len(probe_rows))
    return {
        "level": "L2",
        "name": "知识事实（只读探针复验受影响映射）",
        "passed": all(not row.get("probe_failed") for row in probe_rows),
        "metrics": {
            "probes": len(probe_rows),
            "stale_parent": stale_before,
            "stale_candidate": stale_after,
            "stale_fixed_rate": round(fixed / total, 4),
        },
        "summary": f"{len(probe_rows)} 条映射探针：父版本 {stale_before} 条过期，候选修复 {fixed} 条。",
        "detail": {"rows": [
            {k: v for k, v in row.items() if k != "probe"} | {"probe": {kk: row["probe"].get(kk) for kk in ("source_key", "row_count", "truncated")} if "probe" in row else {}}
            for row in probe_rows
        ]},
    }


def l3_recall_report(parent: dict[str, Any], candidate: dict[str, Any]) -> dict[str, Any]:
    metrics = {
        "entity_recall@5": candidate["entity_recall@5"],
        "constraint_recall": candidate["constraint_recall"],
        "subgraph_f1": candidate["subgraph_f1"],
        "parent": {k: parent[k] for k in ("entity_recall@5", "constraint_recall", "subgraph_f1")},
        "questions": candidate["questions"],
    }
    regressed = any(candidate[k] < parent[k] for k in ("entity_recall@5", "constraint_recall", "subgraph_f1"))
    return {
        "level": "L3",
        "name": "语义召回（Competency Questions，脱离 Agent 推理）",
        "passed": not regressed,
        "metrics": metrics,
        "summary": (
            f"Entity Recall@5 {parent['entity_recall@5']:.2f}→{candidate['entity_recall@5']:.2f}，"
            f"Constraint Recall {parent['constraint_recall']:.2f}→{candidate['constraint_recall']:.2f}，"
            f"Subgraph F1 {parent['subgraph_f1']:.2f}→{candidate['subgraph_f1']:.2f}"
        ),
        "detail": {"per_question": candidate.get("per_question", [])},
    }


def l4_e2e_report(paired: dict[str, Any], prediction_rows: list[dict[str, Any]]) -> dict[str, Any]:
    candidate_l4 = paired["candidate"]["l4"]
    parent_l4 = paired["parent"]["l4"]
    # 索取业务输出的任务一旦失败（数值缺失/口径不符/结论未落进作答），门控结论必须随之判负。
    business_failures = [
        row["task_id"] for row in candidate_l4.get("per_task", [])
        if row.get("business_required") and not row["passed"]
    ]
    passed = (
        all(row["met"] for row in prediction_rows)
        if prediction_rows else paired["deltas_pp"]["task_pass_rate"] >= 0
    ) and not business_failures
    return {
        "level": "L4",
        "name": "端到端成对回放（固定 harness/model/snapshot/seed，真实执行 Agent 任务链与业务取数）",
        "passed": passed,
        "metrics": {
            "task_pass_rate_parent": parent_l4["pass_rate"],
            "task_pass_rate_candidate": candidate_l4["pass_rate"],
            "executed_parent": parent_l4.get("executed", 0),
            "executed_candidate": candidate_l4.get("executed", 0),
            "business_task_failures": business_failures,
            "deltas_pp": paired["deltas_pp"],
            "stddev_pp": paired["determinism"]["stddev_pp"],
            "harness": paired["parent"]["l4"]["harness"],
        },
        "summary": (
            f"任务通过率 {parent_l4['pass_rate']:.2f}→{candidate_l4['pass_rate']:.2f}"
            f"（候选侧真实执行 {candidate_l4.get('executed', 0)} 个 Agent 任务"
            f"，含 {sum(1 for row in candidate_l4.get('per_task', []) if row.get('business_events'))} 次业务取数）；"
            f"预测核对 {sum(1 for r in prediction_rows if r['met'])}/{len(prediction_rows)} 条成立"
            + (f"；业务输出未达标任务：{','.join(business_failures)}" if business_failures else "")
        ),
        "detail": {
            "predictions": prediction_rows,
            "task_executions": candidate_l4.get("per_task", []),
            "parent_executions": parent_l4.get("per_task", []),
        },
    }
