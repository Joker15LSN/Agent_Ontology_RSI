"""受控 L4 Workflow 进化：白名单算子上的 Plan DAG 编排、校验与收益复算（§3.2 / §6.2）。

L4 是"在**预定义安全算子库**上搜索更优编排"，不是自由生成工作流。本模块因此只有三类职责：

* :func:`validate` —— 四道闸门：算子白名单、节点数上限、依赖无环、预算与权限约束。任何一条不过
  就把候选标成 ``gate: rejected`` 并给出原因，Worker 不会拿它去评测或发布；
* :func:`explore` —— 在版本化模板集合内**选优**（AFlow 思想的最小可复算版本）：收益不采信模板自带
  的宣称数字，而由 :func:`makespan_ms` 从节点预算与依赖拓扑重新算出关键路径，再与串行基线对比；
* :func:`plan` —— 输出 Worker 可直接消费的并行波次（每波并行执行，波间串行）。

模板来自版本化种子（``l4_templates``）——请求体里没有任何字段能让调用方自带算子或依赖图，
"偷偷塞一个自定义工作流"在契约层就不成立（见 :mod:`.contracts` 的 ``extra="forbid"``）。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from .contracts import L4_MAX_NODES, L4_OPERATORS

# 全图预算上限（ms）：关键路径超过它就不进评测（离线算力爆炸防护，§6.2 P3 踩坑预防）。
L4_BUDGET_MS = 9000
# 模板宣称收益与实测收益的容差（百分点）：超出即视为资产与代码脱钩，标记复核。
SAVING_TOLERANCE_PP = 6.0
# 算子权限档：DynamicTeamSpawn 会拉起子 Agent，需要 scoped 授权；其余三个是只读编排。
OPERATOR_TIERS: dict[str, str] = {"DynamicTeamSpawn": "scoped"}
DEFAULT_OPERATOR_TIER = "read"


def tier_of(operator: str) -> str:
    return OPERATOR_TIERS.get(operator, DEFAULT_OPERATOR_TIER)


def _budget(node: Mapping[str, Any], budgets: Mapping[str, int]) -> int:
    explicit = node.get("budget_ms")
    if isinstance(explicit, (int, float)) and explicit > 0:
        return int(explicit)
    return int(budgets.get(str(node.get("operator") or ""), 1000))


def materialize(template: Mapping[str, Any], operator_budgets: Mapping[str, int]) -> dict[str, Any]:
    """模板 → 带预算的执行图（每节点补齐 budget_ms / depends_on，保留版本化模板标识）。"""
    nodes: list[dict[str, Any]] = []
    for index, node in enumerate(template.get("nodes") or []):
        operator = str(node.get("operator") or "")
        nodes.append(
            {
                "id": str(node.get("id") or f"n{index + 1}"),
                "operator": operator,
                "tier": tier_of(operator),
                "depends_on": [str(dep) for dep in node.get("depends_on") or []],
                "budget_ms": _budget(node, operator_budgets),
                "branch": node.get("branch"),
                "spawn": list(node.get("spawn") or []) or None,
                "checks": list(node.get("checks") or []) or None,
            }
        )
    return {
        "template_id": str(template.get("id") or ""),
        "title": str(template.get("title") or ""),
        "domains": [str(domain) for domain in template.get("domains") or []],
        "nodes": nodes,
        "max_nodes": L4_MAX_NODES,
        "budget_ms": L4_BUDGET_MS,
        "baseline_serial_ms": int(template.get("serial_baseline_ms") or 0),
        "claimed_saving_percent": float(template.get("estimated_saving_percent") or 0.0),
    }


def layers(graph: Mapping[str, Any]) -> list[list[str]]:
    """依赖拓扑分层（同层可并行）。存在环或悬空依赖时抛 ValueError，由调用方转成拒绝原因。"""
    ids = [str(node["id"]) for node in graph.get("nodes") or []]
    known = set(ids)
    deps: dict[str, list[str]] = {}
    for node in graph.get("nodes") or []:
        wanted = [str(dep) for dep in node.get("depends_on") or []]
        dangling = [dep for dep in wanted if dep not in known]
        if dangling:
            raise ValueError(f"节点 {node['id']} 依赖不存在: {dangling}")
        deps[str(node["id"])] = wanted
    placed: dict[str, int] = {}
    visiting: set[str] = set()

    def depth(node_id: str) -> int:
        if node_id in placed:
            return placed[node_id]
        if node_id in visiting:
            raise ValueError(f"依赖成环: {node_id}")
        visiting.add(node_id)
        placed[node_id] = 1 + max((depth(dep) for dep in deps[node_id]), default=0)
        visiting.discard(node_id)
        return placed[node_id]

    for node_id in ids:
        depth(node_id)
    buckets: dict[int, list[str]] = {}
    for node_id in ids:
        buckets.setdefault(placed[node_id], []).append(node_id)
    return [sorted(buckets[key]) for key in sorted(buckets)]


def makespan_ms(graph: Mapping[str, Any]) -> int:
    """关键路径 = 每波（并行层）最大耗时之和；无依赖分支因此真正并行。"""
    budgets = {str(node["id"]): int(node.get("budget_ms") or 0) for node in graph.get("nodes") or []}
    return sum(max((budgets.get(node_id, 0) for node_id in wave), default=0) for wave in layers(graph))


def serial_cost_ms(graph: Mapping[str, Any]) -> int:
    """串行基线 = 全部节点耗时之和（同图、同口径，收益可复算）。"""
    return sum(int(node.get("budget_ms") or 0) for node in graph.get("nodes") or [])


def validate(
    graph: Mapping[str, Any],
    *,
    granted_tiers: Sequence[str] = ("read",),
) -> list[str]:
    """四道闸门的问题清单（空 = 通过）。"""
    problems: list[str] = []
    nodes = list(graph.get("nodes") or [])
    if not nodes:
        return ["L4 DAG 没有节点"]
    if len(nodes) > int(graph.get("max_nodes") or L4_MAX_NODES):
        problems.append(f"节点数 {len(nodes)} 超过受控上限 {graph.get('max_nodes') or L4_MAX_NODES}")
    for node in nodes:
        operator = str(node.get("operator") or "")
        if operator not in L4_OPERATORS:
            problems.append(f"算子 {operator or '∅'} 不在 L4 白名单内")
        if str(node.get("tier") or tier_of(operator)) not in granted_tiers:
            problems.append(f"算子 {operator} 需要 {node.get('tier')} 权限，当前身份未持有")
    ids = [str(node.get("id") or "") for node in nodes]
    if len(set(ids)) != len(ids):
        problems.append("节点 id 重复")
    try:
        waves = layers(graph)
    except ValueError as error:
        problems.append(str(error))
        return problems
    span = makespan_ms(graph)
    if span > int(graph.get("budget_ms") or L4_BUDGET_MS):
        problems.append(f"关键路径 {span}ms 超出预算 {graph.get('budget_ms') or L4_BUDGET_MS}ms")
    budget = int(graph.get("baseline_serial_ms") or 0)
    if budget and span >= budget:
        problems.append(f"编排后关键路径 {span}ms 未优于串行基线 {budget}ms")
    parallel_width = max((len(wave) for wave in waves), default=1)
    if parallel_width <= 1 and budget:
        problems.append("DAG 无并行波次，不构成编排收益")
    return problems


def plan(
    graph: Mapping[str, Any],
    *,
    granted_tiers: Sequence[str] = ("read",),
) -> dict[str, Any]:
    """校验 + 复算：给出波次、关键路径、实测收益与判定（Worker 与页面共读这一份）。"""
    problems = validate(graph, granted_tiers=granted_tiers)
    span = 0
    waves: list[list[str]] = []
    try:
        waves = layers(graph)
        span = makespan_ms(graph)
    except ValueError:
        pass
    serial = serial_cost_ms(graph)
    baseline = int(graph.get("baseline_serial_ms") or 0) or serial
    measured = round((baseline - span) * 100.0 / baseline, 1) if baseline else 0.0
    drift = round(abs(measured - float(graph.get("claimed_saving_percent") or 0.0)), 1)
    out = dict(graph)
    out.update(
        {
            "waves": waves,
            "parallel_width": max((len(wave) for wave in waves), default=0),
            "critical_path_ms": span,
            "serial_cost_ms": serial,
            "saving_percent": measured if not problems else 0.0,
            "claimed_saving_percent": float(graph.get("claimed_saving_percent") or 0.0),
            "claim_drift_pp": drift,
            "claim_consistent": drift <= SAVING_TOLERANCE_PP,
            "gate": "pass" if not problems else "rejected",
            "problems": problems,
            "operators": sorted({str(node.get("operator") or "") for node in graph.get("nodes") or []}),
            "allowed_operators": list(L4_OPERATORS),
        }
    )
    return out


def explore(
    templates: Sequence[Mapping[str, Any]],
    operator_budgets: Mapping[str, int],
    *,
    domains: Sequence[str] | None = None,
    granted_tiers: Sequence[str] = ("read", "scoped"),
) -> dict[str, Any] | None:
    """在版本化模板集合内为给定业务域选优（收益最高且通过闸门）；无可用模板返回 None。"""
    wanted = {str(domain) for domain in domains or []}
    ranked: list[dict[str, Any]] = []
    for template in templates:
        graph = materialize(template, operator_budgets)
        if wanted and graph["domains"] and not (set(graph["domains"]) & wanted):
            continue
        candidate = plan(graph, granted_tiers=granted_tiers)
        if candidate["gate"] == "pass":
            ranked.append(candidate)
    if not ranked:
        return None
    ranked.sort(key=lambda item: (-item["saving_percent"], item["critical_path_ms"], item["template_id"]))
    return ranked[0]


__all__ = [
    "DEFAULT_OPERATOR_TIER",
    "L4_BUDGET_MS",
    "OPERATOR_TIERS",
    "SAVING_TOLERANCE_PP",
    "explore",
    "layers",
    "makespan_ms",
    "materialize",
    "plan",
    "serial_cost_ms",
    "tier_of",
    "validate",
]
