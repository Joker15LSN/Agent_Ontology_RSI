"""1–3 跳防环血缘影响面分析：内存遍历与 PostgreSQL 递归 CTE 双适配器。

唯一入口 :func:`analyze_impact` 返回受影响资产清单
（``[{id, kind, label, hop}]``，kind ∈ concept|metric|rule|agent）。同一语义另有
:func:`sql_impact_cte`——参考实现里 Phase 1 的 `WITH RECURSIVE … CYCLE` SQL，
供 governance-verify 在真库上对拍两条实现是否一致（双适配器验证，规则只写一份）。

遍历方向是"下游"：改了 X，谁依赖 X（source=X 的边指向 target=依赖方），与
d04-reference 的血缘 SQL 同向；derivation/composition/association 参与遍历，
hierarchy/equivalence 是对称或静态结构，不计传播。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from .patch import CandidateGraph

#: 参与影响传播的关系类型，与参考 SQL 的 r.relation_type IN (...) 单点对应。
IMPACT_RELATION_TYPES = ("derivation", "composition", "association")

MAX_HOPS = 3


def analyze_impact(
    graph: CandidateGraph,
    seed_ids: list[str],
    *,
    agents: list[dict[str, Any]],
    now: datetime,
    max_hops: int = MAX_HOPS,
) -> list[dict[str, Any]]:
    """从变更点出发做 BFS，visited 防环，hop 距离即传播层级。"""
    adjacency: dict[str, list[str]] = {}
    for row in graph.relations:
        if row["relation_type"] not in IMPACT_RELATION_TYPES:
            continue
        if row.get("expired_at") is not None:
            continue
        if row["valid_from"] > now:
            continue
        if row.get("valid_to") is not None and row["valid_to"] <= now:
            continue
        adjacency.setdefault(row["source_id"], []).append(row["target_id"])

    terms = {row["term_id"]: row for row in graph.terms}
    distances: dict[str, int] = {}
    frontier = {sid for sid in seed_ids if sid in terms or sid in {r["mapping_id"] for r in graph.mappings}}
    hop = 0
    while frontier and hop < max_hops:
        hop += 1
        nxt: set[str] = set()
        for node in frontier:
            for down in adjacency.get(node, ()):
                if down not in distances and down not in seed_ids:
                    distances[down] = hop
                    nxt.add(down)
        frontier = nxt

    items: list[dict[str, Any]] = []
    for term_id, distance in sorted(distances.items(), key=lambda kv: (kv[1], kv[0])):
        term = terms.get(term_id)
        if term is None or term.get("expired_at") is not None:
            continue
        kind = "metric" if term["entity_kind"] == "business_metric" else "concept"
        items.append({"id": term_id, "kind": kind, "label": term["name"], "hop": distance})

    affected = set(distances) | set(seed_ids)
    for row in graph.constraints:
        if row.get("expired_at") is not None:
            continue
        if set(row["target_ids"]) & affected:
            items.append({
                "id": row["constraint_id"],
                "kind": "rule",
                "label": row.get("title") or row["natural_language_rule"][:40],
                "hop": min((distances.get(t, 1) for t in row["target_ids"] if t in distances), default=1),
            })
    for agent in agents:
        if set(agent.get("watches") or []) & affected:
            items.append({
                "id": agent["agent_id"],
                "kind": "agent",
                "label": agent.get("label", agent["agent_id"]),
                "hop": min((distances.get(t, 1) for t in agent["watches"] if t in distances), default=1),
            })
    return items


def sql_impact_query(candidate_ver: str, seed_term_id: str) -> str:
    """可直接执行的候选版本影响面 SQL（无绑定参数，内联白名单校验过的标识串）。"""
    ver = _literal(candidate_ver)
    seed = _literal(seed_term_id)
    return f"""
WITH RECURSIVE impact_graph(term_id, hop_distance) AS (
    SELECT r.target_id, 1
    FROM ontology.relation r
    WHERE r.ontology_ver = {ver}
      AND r.source_id = {seed}
      AND r.source_id <> r.target_id
      AND r.target_id <> {seed}
      AND r.relation_type IN ('derivation', 'composition', 'association')
      AND r.expired_at IS NULL
      AND r.valid_period @> now()
    UNION ALL
    SELECT r.target_id, ig.hop_distance + 1
    FROM ontology.relation r
    JOIN impact_graph ig ON r.source_id = ig.term_id
    WHERE ig.hop_distance < 3
      AND r.source_id <> r.target_id
      AND r.target_id <> {seed}
      AND r.ontology_ver = {ver}
      AND r.relation_type IN ('derivation', 'composition', 'association')
      AND r.expired_at IS NULL
      AND r.valid_period @> now()
) CYCLE term_id SET is_cycle USING path
SELECT t.term_id AS affected_node,
       t.name    AS affected_name,
       t.governance_tier AS max_tier,
       MIN(ig.hop_distance) AS hop_distance,
       COALESCE(array_agg(DISTINCT c.constraint_id) FILTER (WHERE c.constraint_id IS NOT NULL), '{{}}') AS affected_rules
FROM impact_graph ig
JOIN ontology.term t
  ON t.term_id = ig.term_id AND t.ontology_ver = {ver} AND t.expired_at IS NULL
LEFT JOIN ontology.constraint_rule c
  ON t.term_id = ANY(c.target_ids) AND c.ontology_ver = {ver} AND c.expired_at IS NULL
WHERE NOT ig.is_cycle
GROUP BY t.term_id, t.name, t.governance_tier
ORDER BY hop_distance ASC;
"""


def _literal(value: str) -> str:
    """内联前强制走标识白名单，杜绝 SQL 注入（DSL 层已校验，此处二次设防）。"""
    from .contracts import _ID_PATTERN, InvalidPatch

    if not _ID_PATTERN.match(value):
        raise InvalidPatch(f"非法标识串，拒绝进入 SQL：{value!r}")
    return f"'{value}'"
