"""确定性一致性校验：在进入昂贵评测之前，用毫秒级规则拦截低级错误。

单一入口 :func:`run_deterministic_checks`，输入候选图、输出发现列表
（``{code, detail, targets}``）。规则与 PostgreSQL 层一一对偶：这里拦截的是
"逻辑上不该存在"的候选，PG 的 EXCLUDE/触发器是"就算绕过引擎也写不进去"的兜底
——同一份规则语义，两个落点（codebase-design：一个规则一个入口，双适配器对拍）。

可选的 pySHACL 语义标准校验（纯 Python、内存 RDF，零外部图库）以
:func:`shacl_report` 提供；依赖缺失时如实报告 ``skipped`` 与原因，而不是假装通过。
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from .patch import CandidateGraph

#: 参与"必须有 Mapping + Evidence"强制约束的依赖边类型（对称关系允许成环）。
DEPENDENCY_TYPES = ("hierarchy", "composition", "derivation")

SHACL_PATH = Path(__file__).resolve().parent / "shacl" / "enterprise_metric_shapes.ttl"


def _live(row: dict[str, Any], now: datetime) -> bool:
    if row.get("expired_at") is not None:
        return False
    if row["valid_from"] > now:
        return False
    return row.get("valid_to") is None or row["valid_to"] > now


def _finding(code: str, detail: str, targets: list[str]) -> dict[str, Any]:
    return {"code": code, "detail": detail, "targets": sorted(set(targets))}


def _check_metric_binding(graph: CandidateGraph, now: datetime) -> list[dict[str, Any]]:
    """权威轨道业务指标必须至少绑定 1 条有效 Mapping 且证据链非空。

    自适应草稿（track='adaptive'）豁免：L1 冷启动概念允许先立语义、后补映射，
    与种子装载不变量 `check_invariants` 的口径一致。
    """
    findings: list[dict[str, Any]] = []
    for term in graph.terms:
        if not _live(term, now):
            continue
        if term["entity_kind"] != "business_metric" or term["track"] != "authoritative":
            continue
        term_id = term["term_id"]
        mappings = [
            row for row in graph.mappings
            if row["term_id"] == term_id and _live(row, now)
        ]
        if not mappings:
            findings.append(_finding(
                "MISSING_MAPPING",
                f"权威指标 {term_id} 在候选版本没有任何有效数据映射，禁止进入影响面分析。",
                [term_id],
            ))
            continue
        mapping_ids = {row["mapping_id"] for row in mappings}
        chained = any(
            set(row.get("evidence_ids") or []) for row in mappings
        ) or any(
            _live(ev, now) and set(ev["target_ids"]) & (mapping_ids | {term_id})
            for ev in graph.evidences
        )
        if not chained:
            findings.append(_finding(
                "MISSING_EVIDENCE",
                f"权威指标 {term_id} 的映射缺少证据链（evidence 既未指向指标也未指向映射）。",
                sorted(mapping_ids | {term_id}),
            ))
    return findings


def _check_temporal(graph: CandidateGraph) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    for row in graph.terms:
        if row.get("valid_to") is not None and row["valid_to"] <= row["valid_from"]:
            findings.append(_finding(
                "TEMPORAL_WINDOW",
                f"term {row['term_id']} 的业务有效期闭开区间非法（valid_to <= valid_from）。",
                [row["term_id"]],
            ))
        if row.get("expired_at") is not None and row["expired_at"] <= row["created_at"]:
            findings.append(_finding(
                "SYSTEM_TIME",
                f"term {row['term_id']} 的系统失效时刻不晚于创建时刻。",
                [row["term_id"]],
            ))
    # 同 (term, track) 的 live 行不得区间重叠——镜像 PG 的 EXCLUDE USING gist。
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in graph.terms:
        if row.get("expired_at") is None:
            grouped.setdefault((row["term_id"], row["track"]), []).append(row)
    for (term_id, track), rows in grouped.items():
        if len(rows) < 2:
            continue
        overlapping = False
        for i in range(len(rows)):
            for j in range(i + 1, len(rows)):
                a, b = rows[i], rows[j]
                a_end = a.get("valid_to")
                b_end = b.get("valid_to")
                if (a_end is None or b["valid_from"] < a_end) and (b_end is None or a["valid_from"] < b_end):
                    overlapping = True
        if overlapping:
            findings.append(_finding(
                "TEMPORAL_OVERLAP",
                f"term {term_id}（轨道 {track}）存在重叠的权威时间区间，EXCLUDE 约束会在候选事务提交时拒绝。",
                [term_id],
            ))
        else:
            findings.append(_finding(
                "DUPLICATE_ROWS",
                f"term {term_id}（轨道 {track}）在候选版本出现 {len(rows)} 行，违反每轨道单行假设。",
                [term_id],
            ))
    return findings


def _check_cycles(graph: CandidateGraph, now: datetime, *, limit: int = 3) -> list[dict[str, Any]]:
    """hierarchy/composition/derivation 依赖边必须无环（迭代式三色 DFS）。"""
    adjacency: dict[str, set[str]] = {}
    for row in graph.relations:
        if row["relation_type"] in DEPENDENCY_TYPES and _live(row, now):
            adjacency.setdefault(row["source_id"], set()).add(row["target_id"])
    WHITE, GRAY, BLACK = 0, 1, 2
    state: dict[str, int] = {}
    findings: list[dict[str, Any]] = []
    reported: set[tuple[str, ...]] = set()
    for root in sorted(adjacency):
        if state.get(root, WHITE) != WHITE:
            continue
        state[root] = GRAY
        stack: list[tuple[str, Any]] = [(root, iter(sorted(adjacency.get(root, ()))))]
        path = [root]
        while stack and len(findings) < limit:
            node, successors = stack[-1]
            descended = False
            for nxt in successors:
                colour = state.get(nxt, WHITE)
                if colour == GRAY:
                    cycle = path[path.index(nxt):] + [nxt]
                    key = tuple(sorted(set(cycle)))
                    if key not in reported:
                        reported.add(key)
                        findings.append(_finding(
                            "CYCLE",
                            "依赖边出现循环定义：" + " → ".join(cycle) + "。派生/组成/层级关系禁止成环。",
                            cycle,
                        ))
                    continue
                if colour == WHITE:
                    state[nxt] = GRAY
                    path.append(nxt)
                    stack.append((nxt, iter(sorted(adjacency.get(nxt, ())))))
                    descended = True
                    break
            if not descended:
                stack.pop()
                state[node] = BLACK
                path.pop()
    return findings


def _check_references(graph: CandidateGraph) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    concepts = {row["term_id"] for row in graph.terms}
    assets = graph.asset_ids()
    for row in graph.relations:
        missing = [side for side in (row["source_id"], row["target_id"]) if side not in concepts]
        if missing:
            findings.append(_finding(
                "DANGLING_RELATION",
                f"关系 {row['relation_id']} 引用了候选版本不存在的概念 {missing}。",
                missing,
            ))
    for row in graph.mappings:
        if row["term_id"] not in concepts:
            findings.append(_finding(
                "DANGLING_MAPPING",
                f"映射 {row['mapping_id']} 绑定的概念 {row['term_id']} 不存在。",
                [row["term_id"]],
            ))
    for row in graph.constraints:
        dangling = sorted(set(row["target_ids"]) - assets)
        if dangling:
            findings.append(_finding(
                "DANGLING_RULE_TARGET",
                f"规则 {row['constraint_id']} 的 target_ids 含未知资产 {dangling}。",
                dangling,
            ))
    for row in graph.evidences:
        dangling = sorted(set(row["target_ids"]) - assets)
        if dangling:
            findings.append(_finding(
                "DANGLING_EVIDENCE_TARGET",
                f"证据 {row['evidence_id']} 的 target_ids 含未知资产 {dangling}。",
                dangling,
            ))
    return findings


def run_deterministic_checks(graph: CandidateGraph, *, now: datetime) -> list[dict[str, Any]]:
    """全部确定性规则的唯一入口；返回空列表即结构合格。"""
    findings: list[dict[str, Any]] = []
    findings.extend(_check_temporal(graph))
    findings.extend(_check_references(graph))
    findings.extend(_check_cycles(graph, now))
    findings.extend(_check_metric_binding(graph, now))
    return findings


def _metric_nodes(graph: CandidateGraph, now: datetime) -> list[dict[str, Any]]:
    return [
        row for row in graph.terms
        if _live(row, now) and row["entity_kind"] == "business_metric" and row["track"] == "authoritative"
    ]


def shacl_report(graph: CandidateGraph, *, now: datetime) -> dict[str, Any]:
    """可选的 W3C SHACL 语义标准校验（离线内存模式）。

    把候选版本里"权威业务指标"子图映射为 RDFLib 图，用纯 Python pySHACL 校验
    `enterprise_metric_shapes.ttl`。依赖缺失或执行失败返回 ``skipped`` + 原因，
    门控层把 skipped 视为"该证据不可用"，绝不视为通过。
    """
    try:
        from rdflib import Graph, Literal, Namespace, RDF, URIRef  # type: ignore
        from pyshacl import validate  # type: ignore
    except ImportError as error:
        return {"status": "skipped", "reason": f"pySHACL 依赖不可用：{error}"}
    try:
        ent = Namespace("https://enterprise.internal/ontology#")
        xsd_datetime = URIRef("http://www.w3.org/2001/XMLSchema#dateTime")
        data = Graph()
        for term in _metric_nodes(graph, now):
            node = URIRef(ent + f"metric_{term['term_id'].replace(':', '_')}")
            data.add((node, RDF.type, ent.BusinessMetric))
            data.add((node, ent.validAt, Literal(term["valid_from"], datatype=xsd_datetime)))
            for mapping in graph.mappings:
                if mapping["term_id"] == term["term_id"] and _live(mapping, now):
                    m_node = URIRef(ent + f"mapping_{mapping['mapping_id'].replace(':', '_')}")
                    data.add((m_node, RDF.type, ent.Mapping))
                    data.add((node, ent.mappedTo, m_node))
            for rule in graph.constraints:
                if term["term_id"] in rule["target_ids"] and _live(rule, now):
                    c_node = URIRef(ent + f"rule_{rule['constraint_id'].replace(':', '_')}")
                    data.add((c_node, RDF.type, ent.Constraint))
                    data.add((node, ent.governedBy, c_node))
        shapes = Graph()
        shapes.parse(str(SHACL_PATH), format="turtle")
        conforms, results, _text = validate(data, shacl_graph=shapes, inference="none", abort_on_first=False)
        from rdflib.namespace import SH  # pySHACL 的 results 是 RDF 图，不是 list

        violations = []
        if isinstance(results, Graph):
            for res in results.subjects(RDF.type, SH.ValidationResult):
                if results.value(res, SH.severity) == SH.Warning:
                    continue  # conforms 只统计 Violation 级结果
                violations.append({
                    "focus": str(results.value(res, SH.focusNode) or ""),
                    "message": str(results.value(res, SH.resultMessage) or ""),
                })
        return {
            "status": "violations" if (violations or not conforms) else "passed",
            "violations": violations,
            "subjects": len(_metric_nodes(graph, now)),
        }
    except Exception as error:  # 图构造或形状文件损坏也必须如实上报
        return {"status": "skipped", "reason": f"SHACL 校验执行失败：{error}"}
