"""Versioned Demo ontology asset: parse, deterministic expansion, seed invariants.

One document feeds both adapters of the read interface, so the workbench path and
the acceptance path reason over identical rows.  Everything derived here is
deterministic: the scale pack is enumerated from ``seed`` and the embeddings are
hashed character trigrams, so no external model participates in either adapter.
"""

from __future__ import annotations

import json
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from hashlib import blake2b
from pathlib import Path
from typing import Any, Iterable, Sequence

from .contracts import Scope

ONTOLOGY_SEED_VERSION = "onto-v1"
EMBEDDING_DIM = 384
ENTITY_KINDS = ("business_object", "business_attribute", "business_metric", "domain_concept")
RELATION_TYPES = ("association", "hierarchy", "composition", "equivalence", "derivation")
TRACKS = ("authoritative", "adaptive")
GOVERNANCE_TIERS = ("L1_ADAPTIVE", "L2_CONTROLLED", "L3_AUTHORITATIVE")
CONSTRAINT_TYPES = ("metric_caliber", "filter_predicate", "time_grain", "org_scope", "permission_boundary")
SEVERITIES = ("HARD_INVARIANT", "SOFT_GUIDANCE")
SOURCE_TYPES = ("metric_platform_api", "sql_table", "business_api", "doc_kb")
GRAINS = ("daily", "monthly", "quarterly", "yearly", "snapshot", "event")
EVIDENCE_TYPES = ("sql_probe", "metric_api_probe", "authoritative_doc", "verified_trajectory")

_ID_FIELDS = ("term_id", "relation_id", "mapping_id", "constraint_id", "evidence_id")

_KIND_LABELS = {
    "business_object": "业务对象",
    "business_attribute": "业务属性",
    "business_metric": "业务指标",
    "domain_concept": "领域概念",
}


def kind_label(kind: str) -> str:
    return _KIND_LABELS.get(kind, kind)


def _instant(value: str | None) -> datetime | None:
    if value in (None, ""):
        return None
    moment = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def char_ngrams(text: str) -> list[str]:
    """Character 2/3-grams of the whitespace-folded text: the embedding's feature set.

    Bigrams and trigrams only.  Single CJK characters carry too little context —
    they make unrelated concepts look adjacent — and dropping them moves the noise
    floor of the Demo vectors from ~0.28 to well under the intended hits' ~0.45.
    """
    cleaned = "".join(ch for ch in text if not ch.isspace())
    grams: list[str] = []
    for size in (2, 3):
        grams.extend(cleaned[i : i + size] for i in range(max(0, len(cleaned) - size + 1)))
    return grams


def embedding_for(text: str, dim: int = EMBEDDING_DIM) -> list[float]:
    """Deterministic synthetic embedding: hashed character n-gram bag, L2-normalised.

    Documented in README as the Demo embedding.  A feature-hashing bag over
    character bigrams and trigrams needs no model, no vocabulary download and no
    network, is byte-reproducible across containers, and still gives the vector leg
    real cosine structure: on the Demo asset every hand-authored query ranks its
    intended concept first while unrelated rows sit near zero.  It measures lexical
    overlap, not meaning — the claim is bounded to that on purpose.
    """
    normalized = unicodedata.normalize("NFKC", text or "").strip().lower()
    vector = [0.0] * dim
    for gram in char_ngrams(normalized):
        bucket = int.from_bytes(blake2b(gram.encode("utf-8"), digest_size=8).digest(), "big")
        vector[bucket % dim] += 1.0
        vector[(bucket >> 32) % dim] += 0.5
    magnitude = sum(value * value for value in vector) ** 0.5
    if magnitude == 0.0:
        return [0.0] * dim
    return [round(value / magnitude, 6) for value in vector]


def embedding_literal(vector: Sequence[float]) -> str:
    """pgvector text form, so the seed never depends on a numpy cast."""
    return "[" + ",".join(f"{value:.6f}" for value in vector) + "]"


def search_text(name: str, aliases: Iterable[str]) -> str:
    """The text every retrieval leg is built from: name plus aliases."""
    return " ".join([name, *aliases])


@dataclass
class OntologyRows:
    """The fully expanded, normalized asset both adapters consume."""

    terms: list[dict[str, Any]] = field(default_factory=list)
    relations: list[dict[str, Any]] = field(default_factory=list)
    mappings: list[dict[str, Any]] = field(default_factory=list)
    constraints: list[dict[str, Any]] = field(default_factory=list)
    evidences: list[dict[str, Any]] = field(default_factory=list)
    seed_version: str = ONTOLOGY_SEED_VERSION
    ontology_version: str = ""
    superseded_version: str = ""
    generator_seed: int = 0
    tenants: list[dict[str, str]] = field(default_factory=list)
    domains: list[dict[str, str]] = field(default_factory=list)
    scale: dict[str, Any] = field(default_factory=dict)
    guard: dict[str, Any] = field(default_factory=dict)

    def concept(self, term_id: str, tenant_id: str, ontology_ver: str) -> dict[str, Any] | None:
        for row in self.terms:
            if row["term_id"] == term_id and row["tenant_id"] == tenant_id and row["ontology_ver"] == ontology_ver:
                return row
        return None

    def counts(self) -> dict[str, int]:
        return {
            "terms": len(self.terms),
            "relations": len(self.relations),
            "mappings": len(self.mappings),
            "constraints": len(self.constraints),
            "evidences": len(self.evidences),
        }


def load_ontology_document(seed_file: Path) -> dict[str, Any]:
    document = json.loads(Path(seed_file).read_text(encoding="utf-8"))
    declared = document.get("seed_version")
    if declared != ONTOLOGY_SEED_VERSION:
        raise ValueError(
            f"Ontology seed {seed_file} declares {declared!r}, expected {ONTOLOGY_SEED_VERSION!r}.",
        )
    return document


def _row(
    source: dict[str, Any],
    *,
    table: str,
    tenant_id: str,
    ontology_ver: str,
    business_domain: str,
) -> dict[str, Any]:
    row = dict(source)
    row["tenant_id"] = tenant_id
    row["ontology_ver"] = ontology_ver
    row["business_domain"] = business_domain
    row.setdefault("acl_tags", [])
    row.setdefault("evidence_ids", [])
    row["aliases"] = list(row.get("aliases") or [])
    row["target_ids"] = list(row.get("target_ids") or [])
    row["valid_from"] = _instant(row.get("valid_from"))
    row["valid_to"] = _instant(row.get("valid_to"))
    row["created_at"] = _instant(row.get("created_at"))
    row["expired_at"] = _instant(row.get("expired_at"))
    if table == "term":
        row["embedding"] = embedding_for(search_text(row["name"], row["aliases"]))
    if table == "relation":
        row["properties"] = row.get("properties") or {}
        row.setdefault("label", row["relation_type"])
    logical_id = next((row[key] for key in _ID_FIELDS if row.get(key)), "?")
    # 这些列在 0005 里是 NOT NULL：文档里写 null 与整键缺失是同一件事，在这里一次收敛，
    # PostgreSQL 适配器与内存适配器因此读到同样的行形状，不必各自补默认值。
    for key, fallback in (("description", ""), ("owner_role", ""), ("verifier", "probe_engine")):
        if row.get(key) is None:
            row[key] = fallback
    if table in ("mapping", "constraint_rule", "evidence") and not row.get("title"):
        row["title"] = logical_id
    missing = [key for key in ("valid_from", "created_at") if row[key] is None]
    if missing:
        raise ValueError(f"{table} 行 {logical_id} 缺少 {'/'.join(missing)}")
    if row["valid_to"] is not None and row["valid_to"] <= row["valid_from"]:
        raise ValueError(f"{table} 行 {logical_id} 的闭开区间 {row['valid_from']}..{row['valid_to']} 非法")
    if row["expired_at"] is not None and row["expired_at"] <= row["created_at"]:
        raise ValueError(f"{table} 行 {logical_id} 的系统时间区间 {row['created_at']}..{row['expired_at']} 非法")
    return row


def _scale_rows(rows: OntologyRows) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Deterministic scale pack: enumerated ids, fixed domains, no sampling randomness.

    Names never collide with the hand-authored core, so the two Demo slices read
    identically with or without the pack while the retrieval and graph legs run
    against a fixed data scale.
    """
    scale = rows.scale or {}
    per_domain = {
        "operation_360": int(scale.get("operation_360", 0)),
        "hr_360": int(scale.get("hr_360", 0)),
    }
    fanout = int(scale.get("relation_fanout", 2))
    anchor = {
        "operation_360": "term:concept:business_region",
        "hr_360": "term:object:org_unit",
    }
    terms: list[dict[str, Any]] = []
    relations: list[dict[str, Any]] = []
    for domain, count in per_domain.items():
        prefix = "ops" if domain == "operation_360" else "hr"
        for index in range(count):
            term_id = f"term:attr:{prefix}_scale:{index:04d}"
            track = "adaptive" if index % 4 == 3 else "authoritative"
            ordinal = f"{index:04d}"
            terms.append(
                _row(
                    {
                        "term_id": term_id,
                        "name": f"{'经营' if domain == 'operation_360' else '人力'}属性_{ordinal}",
                        "aliases": [f"扩展维度_{ordinal}", f"dim_{prefix}_{ordinal}"],
                        "entity_kind": "business_attribute",
                        "description": f"确定性扩展样本 {ordinal}，用于固定规模下的检索与遍历实测。",
                        "track": track,
                        "governance_tier": "L1_ADAPTIVE" if track == "adaptive" else "L2_CONTROLLED",
                        "owner_role": "scale_owner",
                        "acl_tags": [],
                        "valid_from": "2026-01-01T00:00:00+00:00",
                        "valid_to": None,
                        "created_at": "2026-01-05T00:00:00+00:00",
                    },
                    table="term",
                    tenant_id=rows.tenants[0]["id"],
                    ontology_ver=rows.ontology_version,
                    business_domain=domain,
                ),
            )
        for index in range(count - 1):
            source = f"term:attr:{prefix}_scale:{index:04d}"
            target = f"term:attr:{prefix}_scale:{index + 1:04d}"
            relations.append(
                _row(
                    {
                        "relation_id": f"rel:scale:{prefix}:{index:04d}",
                        "source_id": source,
                        "target_id": target,
                        "relation_type": "association",
                        "label": "扩展链",
                        "track": "authoritative",
                        "properties": {},
                        "acl_tags": [],
                        "valid_from": "2026-01-01T00:00:00+00:00",
                        "valid_to": None,
                        "created_at": "2026-01-05T00:00:00+00:00",
                    },
                    table="relation",
                    tenant_id=rows.tenants[0]["id"],
                    ontology_ver=rows.ontology_version,
                    business_domain=domain,
                ),
            )
            if index % max(1, 97 - fanout) == 0:
                relations.append(
                    _row(
                        {
                            "relation_id": f"rel:scale-anchor:{prefix}:{index:04d}",
                            "source_id": anchor[domain],
                            "target_id": f"term:attr:{prefix}_scale:{index:04d}",
                            "relation_type": "association",
                            "label": "扩展回挂（构成有环子图）",
                            "track": "authoritative",
                            "properties": {},
                            "acl_tags": [],
                            "valid_from": "2026-01-01T00:00:00+00:00",
                            "valid_to": None,
                            "created_at": "2026-01-05T00:00:00+00:00",
                        },
                        table="relation",
                        tenant_id=rows.tenants[0]["id"],
                        ontology_ver=rows.ontology_version,
                        business_domain=domain,
                        ),
                )
    return terms, relations


def expand(document: dict[str, Any]) -> OntologyRows:
    rows = OntologyRows(
        seed_version=document["seed_version"],
        ontology_version=document["ontology_version"],
        superseded_version=document.get("superseded_version", ""),
        generator_seed=int(document["seed"]),
        tenants=list(document.get("tenants", [])),
        domains=list(document.get("domains", [])),
        scale=dict(document.get("scale", {})),
        guard=dict(document.get("guard", {})),
    )
    domain_labels = {domain["id"] for domain in rows.domains}
    tenant_labels = {tenant["id"] for tenant in rows.tenants}

    for source in document.get("terms", []):
        rows.terms.append(
            _row(
                source,
                table="term",
                tenant_id=source["tenant_id"],
                ontology_ver=source["ontology_ver"],
                business_domain=source["business_domain"],
            ),
        )

    # ``business_domain`` of every non-term row is derived from the concept it
    # points at, so a row can never claim a domain its own target does not live
    # in — the same-domain invariant the RLS policies rely on.
    term_domains = {
        (row["tenant_id"], row["ontology_ver"], row["term_id"]): row["business_domain"] for row in rows.terms
    }

    def domain_of(tenant_id: str, ontology_ver: str, term_id: str, *, context: str) -> str:
        domain = term_domains.get((tenant_id, ontology_ver, term_id))
        if domain is None:
            raise ValueError(f"{context} 引用了未登记的概念 {term_id}（租户 {tenant_id}，版本 {ontology_ver}）")
        return domain

    for source in document.get("relations", []):
        domain = domain_of(
            source["tenant_id"],
            source["ontology_ver"],
            source["source_id"],
            context=f"relation {source['relation_id']}",
        )
        rows.relations.append(
            _row(
                source,
                table="relation",
                tenant_id=source["tenant_id"],
                ontology_ver=source["ontology_ver"],
                business_domain=domain,
            ),
        )

    for source in document.get("mappings", []):
        rows.mappings.append(
            _row(
                source,
                table="mapping",
                tenant_id=source["tenant_id"],
                ontology_ver=source["ontology_ver"],
                business_domain=domain_of(
                    source["tenant_id"],
                    source["ontology_ver"],
                    source["term_id"],
                    context=f"mapping {source['mapping_id']}",
                ),
            ),
        )
    for source in document.get("constraints", []):
        targets = source.get("target_ids") or []
        if not targets:
            raise ValueError(f"constraint {source['constraint_id']} 没有作用目标")
        known = sorted(
            {
                term_domains.get((source["tenant_id"], source["ontology_ver"], target))
                for target in targets
            }
            - {None},
        )
        if not known:
            raise ValueError(f"constraint {source['constraint_id']} 的目标概念均未登记")
        rows.constraints.append(
            _row(
                source,
                table="constraint",
                tenant_id=source["tenant_id"],
                ontology_ver=source["ontology_ver"],
                business_domain=known[0],
            ),
        )
    for source in document.get("evidences", []):
        rows.evidences.append(
            _row(
                source,
                table="evidence",
                tenant_id=source["tenant_id"],
                ontology_ver=source["ontology_ver"],
                business_domain=source["business_domain"],
            ),
        )

    scale_terms, scale_relations = _scale_rows(rows)
    rows.terms.extend(scale_terms)
    rows.relations.extend(scale_relations)
    problems = check_invariants(rows)
    if problems:
        raise ValueError("本体种子未满足装载不变量：" + "；".join(problems))
    for row in rows.terms:
        if row["business_domain"] not in domain_labels:
            raise ValueError(f"term {row['term_id']} 落在未登记的业务域 {row['business_domain']}")
        if row["tenant_id"] not in tenant_labels:
            raise ValueError(f"term {row['term_id']} 落在未登记的租户 {row['tenant_id']}")
    return rows


def visible_in(row: dict[str, Any], scope: Scope, *, as_of: datetime, known_at: datetime) -> bool:
    """The read rule one row must satisfy to reach a caller — the in-memory twin of the SQL.

    Tenant, business domain and ACL tags are enforced by the row-level-security
    policies in the PostgreSQL adapter and checked here; the bitemporal window is
    a plain predicate in both adapters.  Keeping both halves in one function is
    what lets the two adapters be held to the same answer.
    """
    if row["tenant_id"] != scope.tenant_id or row["ontology_ver"] != scope.ontology_ver:
        return False
    if not scope.may_read(row["business_domain"]):
        return False
    acl_tags = row.get("acl_tags") or []
    if acl_tags and not set(acl_tags) & set(scope.acl_tags):
        return False
    if row["expired_at"] is not None and row["expired_at"] <= known_at:
        return False
    if row["created_at"] > known_at:
        return False
    if row["valid_from"] > as_of:
        return False
    return row["valid_to"] is None or row["valid_to"] > as_of


def effective_slice(scope: Scope) -> tuple[datetime, datetime]:
    return scope.slice.as_of, scope.slice.known_at


def check_invariants(rows: OntologyRows) -> list[str]:
    """Seed-level integrity the database cannot express across bitemporal versions.

    The PostgreSQL side enforces the same rules with CHECK, EXCLUDE and composite
    foreign keys; these run at load time so a broken asset never reaches either
    adapter, and so a rule that spans two timelines (``target_ids`` is an array)
    still has an owner.
    """
    problems: list[str] = []
    keys: set[tuple[str, str, str, str]] = set()
    periods: set[tuple[str, str, str, str, tuple[Any, Any]]] = set()
    for row in rows.terms:
        key = (row["tenant_id"], row["ontology_ver"], row["track"], row["term_id"])
        if key in keys:
            problems.append(f"同一版本/轨道内重复概念 {key}")
        keys.add(key)
        period = (*key, (row["valid_from"], row["valid_to"]))
        if period in periods:
            problems.append(f"概念 {row['term_id']} 的轨道/版本/有效区间完全重复 {period}")
        periods.add(period)
        if row["entity_kind"] not in ENTITY_KINDS:
            problems.append(f"{row['term_id']} 的 entity_kind 非法：{row['entity_kind']}")
        if row["track"] not in TRACKS:
            problems.append(f"{row['term_id']} 的 track 非法：{row['track']}")
        if row["governance_tier"] not in GOVERNANCE_TIERS:
            problems.append(f"{row['term_id']} 的 governance_tier 非法")
    concepts = {(row["tenant_id"], row["ontology_ver"], row["term_id"]) for row in rows.terms}
    # 双轨共用一个概念身份：ontology.concept 的主键就是这三列，若两轨声明的域或类别不一致，
    # 装载会在数据库层撞主键。在这里先判出来，报错才有业务含义。
    identity: dict[tuple[str, str, str], tuple[str, str]] = {}
    for row in rows.terms:
        key = (row["tenant_id"], row["ontology_ver"], row["term_id"])
        shape = (row["business_domain"], row["entity_kind"])
        if identity.setdefault(key, shape) != shape:
            problems.append(f"概念 {key} 的双轨身份不一致：{identity[key]} vs {shape}")
    for row in rows.relations:
        for side in ("source_id", "target_id"):
            if (row["tenant_id"], row["ontology_ver"], row[side]) not in concepts:
                problems.append(f"relation {row['relation_id']} 的 {side}={row[side]} 在同租户同版本内不存在")
        if row["relation_type"] not in RELATION_TYPES:
            problems.append(f"relation {row['relation_id']} 类型非法")
    bound: dict[tuple[str, str, str], set[str]] = {}
    for row in rows.mappings:
        if row["source_type"] not in SOURCE_TYPES:
            problems.append(f"mapping {row['mapping_id']} 的 source_type 非法")
        if row.get("grain") and row["grain"] not in GRAINS:
            problems.append(f"mapping {row['mapping_id']} 的 grain 非法：{row['grain']}")
        if (row["tenant_id"], row["ontology_ver"], row["term_id"]) not in concepts:
            problems.append(f"mapping {row['mapping_id']} 绑定到未登记概念 {row['term_id']}")
        bound.setdefault((row["tenant_id"], row["ontology_ver"], row["term_id"]), set()).add(row["mapping_id"])
    evidence_ids = {row["evidence_id"] for row in rows.evidences}
    for row in rows.mappings:
        unknown = set(row["evidence_ids"]) - evidence_ids
        if unknown:
            problems.append(f"mapping {row['mapping_id']} 引用了不存在的证据 {sorted(unknown)}")
    bindable = {
        row["term_id"]
        for row in rows.terms
    } | {row["mapping_id"] for row in rows.mappings} | {row["constraint_id"] for row in rows.constraints}
    for row in rows.evidences:
        if row["evidence_type"] not in EVIDENCE_TYPES:
            problems.append(f"evidence {row['evidence_id']} 的 evidence_type 非法")
        dangling = {target for target in row["target_ids"] if target not in bindable}
        if dangling:
            problems.append(f"evidence {row['evidence_id']} 指向未知目标 {sorted(dangling)}")
    for row in rows.terms:
        if row["entity_kind"] != "business_metric" or row["ontology_ver"] != rows.ontology_version:
            continue
        if not bound.get((row["tenant_id"], row["ontology_ver"], row["term_id"])):
            problems.append(f"指标 {row['tenant_id']}/{row['term_id']} 缺少有效 Mapping 绑定")
    constrainable = {row["term_id"] for row in rows.terms} | {row["mapping_id"] for row in rows.mappings}
    for row in rows.constraints:
        if row["constraint_type"] not in CONSTRAINT_TYPES:
            problems.append(f"constraint {row['constraint_id']} 类型非法")
        if row["severity"] not in SEVERITIES:
            problems.append(f"constraint {row['constraint_id']} severity 非法")
        if not row["target_ids"]:
            problems.append(f"constraint {row['constraint_id']} 没有作用目标")
        dangling = {target for target in row["target_ids"] if target not in constrainable}
        if dangling:
            problems.append(f"constraint {row['constraint_id']} 作用于未知目标 {sorted(dangling)}")
    return problems



def binding_report(rows: OntologyRows) -> dict[str, Any]:
    """How well the current version's metrics are bound, for the verify entry."""
    metrics = {
        (row["tenant_id"], row["term_id"])
        for row in rows.terms
        if row["entity_kind"] == "business_metric" and row["ontology_ver"] == rows.ontology_version
    }
    mapped = {(row["tenant_id"], row["term_id"]) for row in rows.mappings}
    evidenced = {
        (row["tenant_id"], target)
        for row in rows.evidences
        for target in row["target_ids"]
        if target.startswith("term:")
    }
    for row in rows.mappings:
        if row["evidence_ids"]:
            evidenced.add((row["tenant_id"], row["term_id"]))
    return {
        "metrics": len(metrics),
        "metrics_without_mapping": sorted(f"{tenant}/{term}" for tenant, term in metrics - mapped),
        "metrics_without_evidence": sorted(f"{tenant}/{term}" for tenant, term in metrics - evidenced),
    }
