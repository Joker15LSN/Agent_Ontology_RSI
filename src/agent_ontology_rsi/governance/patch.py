"""确定性 Patch Engine：在隔离候选版本上原子应用 11 项 DSL 操作。

接口只有一个：:func:`apply_patch`——输入是基础本体行的候选副本
:class:`CandidateGraph` 与强类型操作列表，输出是"实际应用的补丁清单"（含每步
old/new 差异，供工作台渲染 Patch Diff）。所有语义都作用在内存行上，PostgreSQL
写入只是把结果重放为 INSERT/UPDATE：规则实现一份、落库形态两种，测试与线上跑
同一条链（codebase-design：interface 即测试面）。

候选隔离靠版本号而不是靠"另一套表"：`ontology_ver = 'O_demo_c…'` 的行与在线
`O_demo` 同表共存，读取面的版本锚点仍指向 current 行，因此候选永远进不了在线
读路径；引擎失败时事务回滚，一行候选都不会残留（原子应用 + 原子回滚）。
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable

from .contracts import (
    TIER_TO_SOURCE_TRACK,
    TIER_TO_TRACK_TIER,
    GuardViolation,
    _Op,
)
from ..ontology.seed import embedding_for, search_text

CANDIDATE_PREFIX = "O_demo_"


def candidate_version(base_ver: str, issue_id: str, attempt: int) -> str:
    """Deterministic candidate id: same inputs, same isolation version."""
    slug = issue_id.replace("iss:", "").replace(":", "-")[:40]
    return f"{base_ver}_c{slug}_a{attempt}"


def is_candidate_ver(ontology_ver: str) -> bool:
    return ontology_ver.startswith(CANDIDATE_PREFIX)


@dataclass
class CandidateGraph:
    """候选版本的五类资产 + 概念身份，全部行都钉在 ``candidate_ver`` 上。"""

    tenant_id: str
    base_version: str
    candidate_ver: str
    terms: list[dict[str, Any]] = field(default_factory=list)
    relations: list[dict[str, Any]] = field(default_factory=list)
    mappings: list[dict[str, Any]] = field(default_factory=list)
    constraints: list[dict[str, Any]] = field(default_factory=list)
    evidences: list[dict[str, Any]] = field(default_factory=list)

    def live_terms(self, term_id: str) -> list[dict[str, Any]]:
        return [row for row in self.terms if row["term_id"] == term_id and row["expired_at"] is None]

    def primary_term(self, term_id: str) -> dict[str, Any] | None:
        rows = self.live_terms(term_id)
        for track in ("authoritative", "adaptive"):
            for row in rows:
                if row["track"] == track:
                    return row
        return rows[0] if rows else None

    def relation(self, relation_id: str) -> dict[str, Any] | None:
        return next((row for row in self.relations if row["relation_id"] == relation_id), None)

    def mapping(self, mapping_id: str) -> dict[str, Any] | None:
        return next((row for row in self.mappings if row["mapping_id"] == mapping_id), None)

    def constraint(self, constraint_id: str) -> dict[str, Any] | None:
        return next((row for row in self.constraints if row["constraint_id"] == constraint_id), None)

    def evidence(self, evidence_id: str) -> dict[str, Any] | None:
        return next((row for row in self.evidences if row["evidence_id"] == evidence_id), None)

    def concept_ids(self) -> set[str]:
        return {row["term_id"] for row in self.terms}

    def asset_ids(self) -> set[str]:
        return (
            self.concept_ids()
            | {row["mapping_id"] for row in self.mappings}
            | {row["constraint_id"] for row in self.constraints}
        )


def clone_candidate(
    rows_by_table: Iterable[tuple[str, list[dict[str, Any]]]],
    *,
    tenant_id: str,
    base_version: str,
    candidate_ver: str,
) -> CandidateGraph:
    """把基础版本的单租户行复制成候选副本（INSERT … SELECT 的内存孪生）。"""
    graph = CandidateGraph(tenant_id=tenant_id, base_version=base_version, candidate_ver=candidate_ver)
    buckets = {
        "term": graph.terms,
        "relation": graph.relations,
        "mapping": graph.mappings,
        "constraint_rule": graph.constraints,
        "evidence": graph.evidences,
    }
    for table, rows in rows_by_table:
        bucket = buckets[table]
        for row in rows:
            if row["tenant_id"] != tenant_id or row["ontology_ver"] != base_version:
                continue
            clone = deepcopy(row)
            clone["ontology_ver"] = candidate_ver
            bucket.append(clone)
    return graph


def _touch(row: dict[str, Any], moment: datetime) -> dict[str, Any]:
    row["created_at"] = moment
    return row


def _guard(detail: str, code: str) -> None:
    raise GuardViolation(detail, code=code)


def _check_source_track(source_track: str, row: dict[str, Any], action: str) -> None:
    """权威覆盖保护：自适应来源不得改写/废弃权威轨道资产（PG 触发器为第二道闸）。"""
    if source_track == "adaptive" and row["track"] == "authoritative":
        _guard(
            f"自适应 Patch 尝试{action}权威口径资产 {row.get('term_id') or row.get('mapping_id') or row.get('constraint_id')}（轨道 {row['track']}），拒绝。",
            "AUTHORITY_OVERRIDE",
        )


def _reindex(term_row: dict[str, Any]) -> None:
    term_row["embedding"] = embedding_for(search_text(term_row["name"], term_row.get("aliases") or []))


def apply_patch(
    graph: CandidateGraph,
    operations: list[_Op],
    *,
    source_tier: str,
    now: datetime,
) -> list[dict[str, Any]]:
    """原子应用一段 DSL；任何违例抛 :class:`GuardViolation`，调用方整笔回滚。

    返回的补丁清单即 ``IssueDetail.candidate.patch`` 的前半部分：每项保留
    ``op``/``summary`` 与强类型载荷，并附上真实发生的 old/new 差异。
    """
    source_track = TIER_TO_SOURCE_TRACK[source_tier]
    applied: list[dict[str, Any]] = []
    for op in operations:
        payload = op.model_dump(exclude={"op", "summary"})
        handler = _HANDLERS[op.op]
        diff = handler(graph, op, source_track=source_track, now=now)
        applied.append({"op": op.op, "summary": op.summary, **payload, **diff})
    return applied


# --------------------------------------------------------------------------- #
# 每个操作的确定性语义
# --------------------------------------------------------------------------- #


def _add_concept(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    if graph.primary_term(op.concept_id):
        _guard(f"ADD_CONCEPT 命中已存在概念 {op.concept_id}", "DUPLICATE")
    domain = next(
        (row["business_domain"] for row in graph.terms if row["business_domain"] == op.domain), None
    )
    if domain is None:
        _guard(f"ADD_CONCEPT 业务域 {op.domain} 不在候选可登记域内", "DOMAIN")
    row = {
        "tenant_id": graph.tenant_id,
        "ontology_ver": graph.candidate_ver,
        "term_id": op.concept_id,
        "business_domain": op.domain,
        "name": op.name,
        "aliases": list(op.aliases),
        "entity_kind": op.entity_kind,
        "description": op.description,
        "track": "adaptive" if op.governance_tier == "L1" else "authoritative",
        "governance_tier": TIER_TO_TRACK_TIER[op.governance_tier],
        "owner_role": op.owner_role,
        "acl_tags": [],
        "valid_from": now,
        "valid_to": None,
        "created_at": now,
        "expired_at": None,
        "properties": {},
    }
    _reindex(row)
    graph.terms.append(row)
    return {"new": {"term_id": op.concept_id, "name": op.name, "entity_kind": op.entity_kind}}


def _add_alias(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    rows = graph.live_terms(op.concept_id)
    if not rows:
        _guard(f"ADD_ALIAS 概念不存在：{op.concept_id}", "REFERENCE")
    target = graph.primary_term(op.concept_id)
    assert target is not None
    old = list(target.get("aliases") or [])
    merged = sorted(set(old) | set(op.aliases))
    target["aliases"] = merged
    _reindex(target)
    _touch(target, now)
    return {"old": {"aliases": old}, "new": {"aliases": merged}}


def _add_property(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    target = graph.primary_term(op.concept_id)
    if target is None:
        _guard(f"ADD_PROPERTY 概念不存在：{op.concept_id}", "REFERENCE")
    if op.property_type == "enum" and not op.enum_values:
        _guard("ADD_PROPERTY 声明 enum 类型必须给出 enum_values", "SHAPE")
    properties = dict(target.get("properties") or {})
    if op.property_name in properties:
        _guard(f"ADD_PROPERTY 属性已存在：{op.concept_id}.{op.property_name}", "DUPLICATE")
    properties[op.property_name] = {
        "type": op.property_type,
        "unit": op.unit,
        "enum_values": op.enum_values,
        "description": op.description,
    }
    target["properties"] = properties
    _touch(target, now)
    return {"new": {"property": op.property_name, "type": op.property_type}}


def _add_relation(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    if graph.relation(op.relation_id):
        _guard(f"ADD_RELATION 关系 id 已存在：{op.relation_id}", "DUPLICATE")
    concepts = graph.concept_ids()
    for side in (op.source_id, op.target_id):
        if side not in concepts:
            _guard(f"ADD_RELATION 端点不在候选概念集内：{side}", "REFERENCE")
    if op.source_id == op.target_id:
        _guard("ADD_RELATION 不允许自环", "CYCLE")
    row = {
        "tenant_id": graph.tenant_id,
        "ontology_ver": graph.candidate_ver,
        "relation_id": op.relation_id,
        "source_id": op.source_id,
        "target_id": op.target_id,
        "relation_type": op.relation_type,
        "label": op.label,
        "track": "adaptive" if source_track == "adaptive" else "authoritative",
        "business_domain": (graph.primary_term(op.source_id) or {}).get("business_domain", "operation_360"),
        "properties": {},
        "evidence_ids": list(op.evidence_ids),
        "acl_tags": [],
        "valid_from": now,
        "valid_to": None,
        "created_at": now,
        "expired_at": None,
    }
    graph.relations.append(row)
    return {"new": {"relation_id": op.relation_id, "type": op.relation_type}}


def _update_mapping(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    row = graph.mapping(op.mapping_id)
    if row is None:
        _guard(f"UPDATE_MAPPING 映射不存在：{op.mapping_id}", "REFERENCE")
    _check_source_track(source_track, row, "改写")
    old = {key: row.get(key) for key in op.set}
    for key, value in op.set.items():
        if key == "priority" and not 0 <= int(value) <= 1000:
            _guard("UPDATE_MAPPING priority 需在 0–1000", "SHAPE")
        row[key] = value
    _touch(row, now)
    return {"old": old, "new": dict(op.set)}


def _update_rule(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    row = graph.constraint(op.constraint_id)
    if row is None:
        _guard(f"UPDATE_RULE 规则不存在：{op.constraint_id}", "REFERENCE")
    _check_source_track(source_track, row, "改写")
    old = {key: row.get(key) for key in op.set}
    for key, value in op.set.items():
        row[key] = value
    _touch(row, now)
    return {"old": old, "new": dict(op.set)}


def _deprecate_concept(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    rows = graph.live_terms(op.concept_id)
    if not rows:
        _guard(f"DEPRECATE_CONCEPT 概念不存在或已废弃：{op.concept_id}", "REFERENCE")
    moment = datetime.fromisoformat(op.valid_to)
    if moment <= rows[0]["valid_from"]:
        _guard("DEPRECATE_CONCEPT 的 valid_to 必须晚于业务生效时刻", "TEMPORAL")
    for row in rows:
        _check_source_track(source_track, row, "废弃")
        row["valid_to"] = moment
        _touch(row, now)
    return {"old": {"valid_to": None}, "new": {"valid_to": op.valid_to}}


def _merge_concept(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    source = graph.primary_term(op.from_id)
    into = graph.primary_term(op.into_id)
    if source is None or into is None:
        _guard(f"MERGE_CONCEPT 端点缺失：{op.from_id} → {op.into_id}", "REFERENCE")
    assert source and into
    _check_source_track(source_track, source, "合并")
    if source["business_domain"] != into["business_domain"]:
        _guard("MERGE_CONCEPT 仅允许同域合并，跨域合并需权威 Owner 走 SPLIT/新链", "SCOPE")
    rewired = 0
    for edge in graph.relations:
        if edge["expired_at"] is not None:
            continue
        touched = False
        if edge["source_id"] == op.from_id:
            edge["source_id"] = op.into_id
            touched = True
        if edge["target_id"] == op.from_id:
            edge["target_id"] = op.into_id
            touched = True
        rewired += int(touched)
    # 端点重挂后自环即无信息量，直接退役。
    graph.relations = [edge for edge in graph.relations if edge["source_id"] != edge["target_id"]]
    for row in graph.mappings:
        if row["term_id"] == op.from_id:
            row["term_id"] = op.into_id
    merged_aliases = sorted(set(into.get("aliases") or []) | set(source.get("aliases") or []) | {source["name"]})
    into["aliases"] = merged_aliases
    _reindex(into)
    for row in graph.live_terms(op.from_id):
        row["valid_to"] = now
        _touch(row, now)
    return {"old": {"from_id": op.from_id}, "new": {"into_id": op.into_id, "rewired_relations": rewired}}


def _split_concept(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    origin = graph.primary_term(op.from_id)
    if origin is None:
        _guard(f"SPLIT_CONCEPT 源概念不存在：{op.from_id}", "REFERENCE")
    assert origin
    _check_source_track(source_track, origin, "拆分")
    concepts = graph.concept_ids()
    created: list[str] = []
    for item in op.into:
        if item["concept_id"] in concepts:
            _guard(f"SPLIT_CONCEPT 新概念已存在：{item['concept_id']}", "DUPLICATE")
        row = deepcopy(origin)
        row["term_id"] = item["concept_id"]
        row["name"] = item["name"]
        row["description"] = f"由 {origin['name']} 拆分而来：{item['name']}。"
        row["aliases"] = [item["name"]]
        # 拆分产物一律先立自适应草稿：新指标必须补 Mapping+证据后才能晋升权威轨道，
        # 这是"指标必须有数据映射"不变量在 SPLIT 路径上的显式化（文档见 architecture）。
        row["track"] = "adaptive"
        row["governance_tier"] = "L1_ADAPTIVE"
        row["valid_from"] = now
        row["valid_to"] = None
        row["created_at"] = now
        row["expired_at"] = None
        _reindex(row)
        graph.terms.append(row)
        created.append(item["concept_id"])
    redirected = 0
    for rule in op.redirects:
        edge = graph.relation(rule["relation_id"])
        if edge is None:
            _guard(f"SPLIT_CONCEPT redirect 引用了不存在的关系 {rule['relation_id']}", "REFERENCE")
        assert edge
        if edge["source_id"] == op.from_id:
            edge["source_id"] = rule["to"]
        elif edge["target_id"] == op.from_id:
            edge["target_id"] = rule["to"]
        else:
            _guard(f"SPLIT_CONCEPT redirect 关系 {rule['relation_id']} 与 {op.from_id} 无关", "REFERENCE")
        if rule["to"] not in concepts | set(created):
            _guard(f"SPLIT_CONCEPT redirect 目标概念未登记：{rule['to']}", "REFERENCE")
        redirected += 1
    return {"old": {"from_id": op.from_id}, "new": {"into": created, "redirected_relations": redirected}}


def _update_schema(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    row = graph.mapping(op.mapping_id)
    if row is None:
        _guard(f"UPDATE_SCHEMA 映射不存在：{op.mapping_id}", "REFERENCE")
    _check_source_track(source_track, row, "改写 schema 画像")
    previous = row.get("schema_profile") or {}
    old_columns = list(previous.get("registered_columns") or [])
    profile = dict(previous)
    profile["registered_columns"] = sorted(
        (set(old_columns) | set(op.added_columns)) - set(op.removed_columns)
    )
    profile.setdefault("enum_changes", []).extend(op.enum_changes)
    profile["drift_recorded_at"] = now.isoformat()
    row["schema_profile"] = profile
    _touch(row, now)
    return {"old": {"registered_columns": old_columns}, "new": {"registered_columns": profile["registered_columns"], "enum_changes": op.enum_changes}}


def _attach_evidence(graph: CandidateGraph, op: Any, *, source_track: str, now: datetime) -> dict[str, Any]:
    if graph.evidence(op.evidence_id):
        _guard(f"ATTACH_EVIDENCE 证据已存在：{op.evidence_id}", "DUPLICATE")
    assets = graph.asset_ids()
    dangling = sorted(set(op.target_ids) - assets)
    if dangling:
        _guard(f"ATTACH_EVIDENCE 引用了未知目标 {dangling}", "REFERENCE")
    term_domains = {row["term_id"]: row["business_domain"] for row in graph.terms}
    mapping_domains = {row["mapping_id"]: row["business_domain"] for row in graph.mappings}
    rule_domains = {row["constraint_id"]: row["business_domain"] for row in graph.constraints}
    domain_lookup = {**mapping_domains, **rule_domains, **term_domains}
    row = {
        "tenant_id": graph.tenant_id,
        "ontology_ver": graph.candidate_ver,
        "evidence_id": op.evidence_id,
        "business_domain": next((domain_lookup[t] for t in op.target_ids if t in domain_lookup), "operation_360"),
        "target_ids": list(op.target_ids),
        "evidence_type": op.evidence_type,
        "title": op.title,
        "description": op.description,
        "source_uri": op.source_uri or None,
        "probe_query": None,
        "observed_sample": op.observed_sample,
        "verified_at": now,
        "ttl_days": op.ttl_days,
        "verifier": "probe_engine",
        "acl_tags": [],
        "valid_from": now,
        "valid_to": None,
        "created_at": now,
        "expired_at": None,
    }
    graph.evidences.append(row)
    return {"new": {"evidence_id": op.evidence_id, "targets": op.target_ids}}


_HANDLERS = {
    "ADD_CONCEPT": _add_concept,
    "ADD_ALIAS": _add_alias,
    "ADD_PROPERTY": _add_property,
    "ADD_RELATION": _add_relation,
    "UPDATE_MAPPING": _update_mapping,
    "UPDATE_RULE": _update_rule,
    "DEPRECATE_CONCEPT": _deprecate_concept,
    "MERGE_CONCEPT": _merge_concept,
    "SPLIT_CONCEPT": _split_concept,
    "UPDATE_SCHEMA": _update_schema,
    "ATTACH_EVIDENCE": _attach_evidence,
}


def candidate_table_rows(graph: CandidateGraph) -> list[tuple[str, list[dict[str, Any]]]]:
    """候选行的落库顺序：concept 身份先行，端点/绑定引用随后。"""
    concepts: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in graph.terms:
        key = (row["tenant_id"], row["ontology_ver"], row["term_id"])
        if key in concepts and row["track"] != "authoritative":
            continue
        concepts[key] = {
            "tenant_id": row["tenant_id"],
            "ontology_ver": row["ontology_ver"],
            "term_id": row["term_id"],
            "business_domain": row["business_domain"],
            "entity_kind": row["entity_kind"],
        }
    return [
        ("concept", list(concepts.values())),
        ("term", graph.terms),
        ("relation", graph.relations),
        ("mapping", graph.mappings),
        ("constraint_rule", graph.constraints),
        ("evidence", graph.evidences),
    ]


def graph_for_checks(graph: CandidateGraph) -> dict[str, list[dict[str, Any]]]:
    """校验与影响分析共享的行视角（单点定义，避免各处各自拼表）。"""
    return {
        "terms": graph.terms,
        "relations": graph.relations,
        "mappings": graph.mappings,
        "constraints": graph.constraints,
        "evidences": graph.evidences,
    }
