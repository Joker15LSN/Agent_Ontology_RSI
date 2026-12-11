"""The converged ontology read interface and its in-memory adapter.

One seam, three methods, two adapters.  ``manifest`` / ``browse`` / ``resolve`` take
a server-resolved :class:`~agent_ontology_rsi.ontology.contracts.Scope` and return
the envelope the workbench, the HTTP routes and the MCP tools all serialize
unchanged, so a caller cannot tell — and must not need to tell — which adapter
answered.  :class:`SeedOntology` reads the versioned seed document;
:class:`agent_ontology_rsi.ontology.postgres.PostgresOntology` reads PostgreSQL 17
under row-level security.  The read *rules* live here and the PostgreSQL adapter
imports them, which is what keeps the two answers comparable; the tests and both
transports drive this same interface.

Rules the interface guarantees:

* a read sees one tenant, one ontology version, the granted business domains, and
  only rows whose ``acl_tags`` the caller holds;
* ``[valid_from, valid_to)`` is tested against ``as_of`` and
  ``created_at <= known_at < expired_at`` against ``known_at`` — a row the system
  had not learned yet, or had already superseded, is absent;
* dual-track merge is authoritative dominance for a same-kind definition, plus a
  safe alias union labelled ``adaptive_verified``;
* graph expansion is undirected, depth-capped, cycle-guarded, and an edge is
  returned only when both of its endpoints are readable;
* an edge that fails that whole-graph test is never *named* in a response: no id, no
  endpoint, no per-edge hop or count rides along in telemetry either, so the trim cannot
  be read back as a structural hint.  It is recorded server-side, in the container log,
  where an operator can still see it;
* reference lists (``target_ids`` on a Detail) carry only identifiers the same scope and
  slice can read — a row that passed authorization may not launder an id that failed it;
* every response is trimmed to its declared token ceiling by dropping whole
  records from the tail, never by truncating one mid-field.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Protocol, Sequence

from .contracts import (
    MAX_DEPTH,
    TOKEN_CEILINGS,
    BrowseResult,
    EntityKind,
    InvalidFilter,
    ManifestResult,
    RelationEdge,
    ResolveRequest,
    ResolveResult,
    Scope,
    TargetUnavailable,
    TermSummary,
    count_tokens,
    merge_alias_lists,
)
from .scope import Release
from .seed import (
    OntologyRows,
    binding_report,
    embedding_for,
    kind_label,
    search_text,
    visible_in,
)

RRF_K = 60
LEG_LIMIT = 40
_graph_log = logging.getLogger("agent_ontology_rsi.ontology.graph")
# Weighted reciprocal-rank fusion: an exact alias hit is a stronger signal than a
# neighbourhood ranking, so the legs enter the same vote at different weights.
# The floor drops the vector leg's hash-collision tail before it can vote at all.
LEG_WEIGHTS = {"exact": 3.0, "trigram": 1.5, "vector": 1.0}
VECTOR_FLOOR = 0.30
ENTITY_KIND_ORDER: tuple[EntityKind, ...] = (
    "business_object",
    "business_attribute",
    "business_metric",
    "domain_concept",
)
FeaturedMetrics = (
    "term:metric:contract_amount",
    "term:metric:contract_completion_rate",
    "term:metric:new_contract_amount",
    "term:metric:collection_amount",
    "term:metric:headcount",
)


class OntologyReader(Protocol):
    """The seam: three reads under a scope, plus the version anchor they are pinned to."""

    @property
    def release(self) -> Release: ...

    def manifest(self, scope: Scope) -> ManifestResult: ...

    def browse(
        self,
        scope: Scope,
        *,
        query: str,
        limit: int,
        domain: str | None,
        kind: str | None,
    ) -> BrowseResult: ...

    def resolve(self, scope: Scope, request: ResolveRequest) -> ResolveResult: ...


# --------------------------------------------------------------------------- #
# Shared read rules — the PostgreSQL adapter imports these, so both adapters fuse,
# merge and budget identically.
# --------------------------------------------------------------------------- #


def normalize(text: str) -> str:
    """Fold a query or label the way every retrieval leg folds it."""
    return " ".join((text or "").strip().lower().split())


def record_graph_trim(scope: Scope, seeds: Sequence[str], blocked: Sequence[dict[str, Any]]) -> None:
    """Keep the whole-graph trim visible where it is safe: the server's own log, never the response.

    The blocked relation ids are exactly what the caller may not learn, so this line must stay
    behind the seam.  WARNING (not INFO) because uvicorn installs no root handler: it is the
    level at which a container log actually shows the event.
    """
    if not blocked:
        return
    _graph_log.warning(
        "ontology graph trim: subject=%s role=%s tenant=%s version=%s seeds=%s blocked=%s",
        scope.subject,
        scope.role,
        scope.tenant_id,
        scope.ontology_ver,
        ",".join(seeds),
        ";".join(f"{row['relation_id']}@hop{row.get('hop', '?')}:{row.get('reason', 'endpoint_not_visible')}" for row in blocked),
    )


def fuse_rrf(legs: Iterable[tuple[str, Sequence[str]]]) -> dict[str, float]:
    """Weighted reciprocal rank fusion: ``sum(weight / (k + rank))`` over named legs.

    Score-scale free, which is why an exact-match list, a ``pg_trgm`` similarity
    list and a pgvector cosine list can be merged without calibrating their very
    different scales against each other; the per-leg weight is the one place where
    the interface says which signal it trusts more.
    """
    fused: dict[str, float] = {}
    for name, order in legs:
        weight = LEG_WEIGHTS.get(name, 1.0)
        for rank, term_id in enumerate(order):
            fused[term_id] = fused.get(term_id, 0.0) + weight / (RRF_K + rank + 1)
    return fused


def rank_order(fused: dict[str, float]) -> list[str]:
    """Fusion score first, term id as the tie-break, so ties never depend on row order."""
    return sorted(fused, key=lambda term_id: (-fused[term_id], term_id))


@dataclass
class MergedTerm:
    """One concept after the dual-track merge, with the provenance the merge created."""

    term_id: str
    name: str
    domain: str
    kind: str
    description: str
    aliases: list[str] = field(default_factory=list)
    added_aliases: list[str] = field(default_factory=list)
    track: str = "authoritative"
    tracks: tuple[str, ...] = ("authoritative",)
    provenance: str = "authoritative"
    score: float | None = None
    governance_tier: str = ""
    owner_role: str = ""
    row: dict[str, Any] = field(default_factory=dict)

    def summary(self) -> TermSummary:
        return TermSummary(
            id=self.term_id,
            name=self.name,
            domain=self.domain,
            kind=self.kind,  # type: ignore[arg-type]
            description=self.description,
            aliases=list(self.aliases),
            track=self.track,  # type: ignore[arg-type]
            score=self.score,
            tracks=list(self.tracks),
            provenance=self.provenance,
            addedAliases=list(self.added_aliases),
            governanceTier=self.governance_tier,
            ownerRole=self.owner_role,
        )


def merge_concepts(rows: Sequence[dict[str, Any]]) -> dict[str, MergedTerm]:
    """Collapse the authoritative and adaptive halves of one concept into one view.

    The authoritative row wins every field (spec §2.1, Authoritative Dominance);
    adaptive aliases are unioned onto it and labelled, because an alias cannot
    contradict a caliber the way a mapping or a constraint can.
    """
    grouped: dict[str, dict[str, dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(row["term_id"], {})[row["track"]] = row
    merged: dict[str, MergedTerm] = {}
    for term_id, by_track in grouped.items():
        primary = by_track.get("authoritative") or by_track["adaptive"]
        adaptive = by_track.get("adaptive")
        aliases = list(primary.get("aliases") or [])
        added: list[str] = []
        if adaptive is not None:
            aliases, added = merge_alias_lists(aliases, adaptive.get("aliases") or [])
        merged[term_id] = MergedTerm(
            term_id=term_id,
            name=primary["name"],
            domain=primary["business_domain"],
            kind=primary["entity_kind"],
            description=primary.get("description") or "",
            aliases=aliases,
            added_aliases=added,
            track="authoritative" if "authoritative" in by_track else "adaptive",
            tracks=tuple(sorted(by_track)),
            provenance="authoritative+adaptive_verified" if added else "authoritative",
            governance_tier=primary.get("governance_tier") or "",
            owner_role=primary.get("owner_role") or "",
            row=primary,
        )
    return merged


def exact_hits(candidates: Sequence[dict[str, Any]], query: str) -> list[str]:
    """Whole-name or whole-alias equality: the leg that is never fuzzy."""
    wanted = normalize(query)
    if not wanted:
        return []
    hits = {
        row["term_id"]
        for row in candidates
        if wanted in {normalize(row["name"]), *(normalize(alias) for alias in row["aliases"])}
    }
    return sorted(hits)


def char_trigrams(text: str) -> set[str]:
    """Trigram set in the shape ``pg_trgm`` builds: space-padded, lowercase, unspaced."""
    cleaned = normalize(text).replace(" ", "")
    if not cleaned:
        return set()
    padded = f"  {cleaned} "
    if len(padded) < 3:
        return {padded}
    return {padded[i : i + 3] for i in range(len(padded) - 2)}


def trigram_score(query: str, text: str) -> float:
    """Trigram overlap as a Jaccard ratio: same signal ``similarity()`` ranks by."""
    left, right = char_trigrams(query), char_trigrams(text)
    if not left or not right:
        return 0.0
    return len(left & right) / len(left | right)


def trigram_hits(candidates: Sequence[dict[str, Any]], query: str) -> list[str]:
    scored = sorted(
        (
            (trigram_score(query, search_text(row["name"], row["aliases"])), row["term_id"])
            for row in candidates
        ),
        key=lambda item: (-item[0], item[1]),
    )
    return [term_id for score, term_id in scored if score > 0.0]


def cosine(left: Sequence[float], right: Sequence[float]) -> float:
    return sum(a * b for a, b in zip(left, right, strict=False))


def vector_hits(
    candidates: Sequence[dict[str, Any]],
    query_vector: Sequence[float],
    *,
    floor: float = VECTOR_FLOOR,
) -> list[str]:
    """Cosine ranking with a similarity floor: below it a row is noise, not a weak hit."""
    scored = sorted(
        ((cosine(row["embedding"], query_vector), row["term_id"]) for row in candidates),
        key=lambda item: (-item[0], item[1]),
    )
    return [term_id for similarity, term_id in scored if similarity >= floor]


def fuse_candidates(
    candidates: Sequence[dict[str, Any]],
    query: str,
    *,
    leg_limit: int = LEG_LIMIT,
) -> tuple[dict[str, MergedTerm], dict[str, list[str]]]:
    """Rank the three legs, fuse them, merge tracks, and normalize the score.

    Returns the merged view keyed by concept id — already carrying ``score`` in
    fused-rank order — plus the raw leg orders for telemetry.
    """
    query_vector = embedding_for(query)
    legs = {
        "exact": exact_hits(candidates, query)[:leg_limit],
        "trigram": trigram_hits(candidates, query)[:leg_limit],
        "vector": vector_hits(candidates, query_vector)[:leg_limit],
    }
    fused = fuse_rrf(legs.items())
    merged = merge_concepts([row for row in candidates if row["term_id"] in fused])
    best = max(fused.values()) if fused else 1.0
    ordered_ids = rank_order(fused)
    for term_id in ordered_ids:
        item = merged.get(term_id)
        if item is not None:
            item.score = round(fused[term_id] / best, 6)
    ordered = {term_id: merged[term_id] for term_id in ordered_ids if term_id in merged}
    return ordered, {name: list(order) for name, order in legs.items()}


def fuse_ids(legs: Sequence[tuple[str, Sequence[str]]]) -> list[str]:
    """Same fusion, for an adapter that already ranked inside SQL."""
    return rank_order(fuse_rrf(legs))


def fit_list_budget(
    base: dict[str, Any],
    items: Sequence[Any],
    *,
    field_name: str,
    ceiling: int,
    render: Callable[[Any], dict[str, Any]],
) -> tuple[list[Any], bool]:
    """Drop whole records from the tail until the serialized body fits the ceiling.

    Trimming whole records rather than characters is the difference between a
    bounded response and a broken one: the caller always gets valid JSON whose
    records are each complete, plus ``truncated`` so the page can say "more exist".
    """
    kept = list(items)
    truncated = False
    while kept:
        payload = dict(base)
        payload[field_name] = [render(item) for item in kept]
        if count_tokens(payload) <= ceiling:
            return kept, truncated
        kept.pop()
        truncated = True
    return kept, truncated


def apply_dominance(
    authoritative: Sequence[dict[str, Any]],
    adaptive: Sequence[dict[str, Any]],
    *,
    axis: str,
    kind: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Authoritative dominance for same-kind definitions, with an audit trail.

    Returns the surviving adaptive rows, the suppressed ones, and one telemetry
    event per conflict — spec §2.1's ``ontology.adaptive_conflict_detected``.  A
    conflict never silently discards data: the suppressed row is reported by id as
    a labelled hint so a reviewer can see what the adaptive layer proposed.
    """
    held = {row[axis] for row in authoritative}
    kept: list[dict[str, Any]] = []
    suppressed: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for row in adaptive:
        if row[axis] in held:
            suppressed.append(row)
            events.append(
                {
                    "event": "ontology.adaptive_conflict_detected",
                    "kind": kind,
                    "axis": axis,
                    "value": row[axis],
                    "adaptive_id": row.get("mapping_id") or row.get("constraint_id"),
                    "resolution": "authoritative_wins",
                },
            )
        else:
            kept.append(row)
    return kept, suppressed, events


def detail_payload(row: dict[str, Any], *, identifier: str, publishable: frozenset[str] | None = None) -> dict[str, Any]:
    """The one shape every Mapping / Constraint / Evidence arrives in (spec §2.2 Detail).

    ``publishable`` is the caller-side read set for this scope and slice: a row that is
    itself readable may still *reference* an object the caller is not granted to, and the
    interface promise is that the response never names one, so references are filtered here.
    """
    target_ids = list(row.get("target_ids") or ([row["term_id"]] if row.get("term_id") else []))
    if publishable is not None:
        target_ids = [item for item in target_ids if item in publishable]
    payload = {
        "id": row[identifier],
        "target_ids": target_ids,
        "title": row.get("title") or row.get("natural_language_rule") or row.get("name") or row[identifier],
        "description": row.get("description"),
        "track": row.get("track"),
        "source_uri": row.get("source_uri") or row.get("physical_ref") or row.get("probe_query"),
        "provenance": row.get("provenance") or row.get(identifier.replace("_id", "_type")) or row.get("track"),
    }
    for key in ("grain", "severity", "constraint_type", "source_type", "evidence_type", "priority", "verified_at"):
        value = row.get(key)
        if value is not None:
            payload[key] = value.isoformat() if isinstance(value, datetime) else value
    return payload


def assemble_resolve(
    *,
    scope: Scope,
    request: ResolveRequest,
    merged: dict[str, MergedTerm],
    reachable: Sequence[str],
    edges: Sequence[dict[str, Any]],
    mappings: Sequence[dict[str, Any]],
    constraints: Sequence[dict[str, Any]],
    evidences: Sequence[dict[str, Any]],
    telemetry: dict[str, Any],
    publishable: frozenset[str],
) -> ResolveResult:
    """Build a resolve payload: both adapters share this, so they agree field for field.

    ``telemetry`` carries only facts about objects that passed authorization — a relation
    trimmed by the whole-graph rule is reported by neither id nor count here, and
    ``publishable`` (every id this scope and slice can read) bounds the reference lists.
    """
    wanted = set(reachable)
    terms = [merged[term_id] for term_id in reachable if term_id in merged]
    live_edges = [
        RelationEdge(
            id=row["relation_id"],
            source_id=row["source_id"],
            target_id=row["target_id"],
            type=row["relation_type"],  # type: ignore[arg-type]
            label=row.get("label") or row["relation_type"],
            track=row["track"],  # type: ignore[arg-type]
        )
        for row in edges
        if row["source_id"] in wanted and row["target_id"] in wanted
    ]

    def by_track(rows: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        materialized = list(rows)
        return (
            [row for row in materialized if row.get("track") == "authoritative"],
            [row for row in materialized if row.get("track") == "adaptive"],
        )

    metric_mappings = [row for row in mappings if row["term_id"] in wanted]
    auth_maps, adaptive_maps = by_track(metric_mappings)
    kept_maps, suppressed_maps, mapping_events = apply_dominance(auth_maps, adaptive_maps, axis="source_type", kind="mapping")

    touched_constraints = [row for row in constraints if wanted & set(row["target_ids"])]
    auth_rules, adaptive_rules = by_track(touched_constraints)
    kept_rules, suppressed_rules, constraint_events = apply_dominance(
        auth_rules,
        adaptive_rules,
        axis="constraint_type",
        kind="constraint",
    )

    if request.include_evidence:
        anchors = wanted | {row["mapping_id"] for row in metric_mappings} | {
            row["constraint_id"] for row in touched_constraints
        }
        live_evidences = [row for row in evidences if set(row["target_ids"]) & anchors]
    else:
        live_evidences = []

    full_telemetry = {
        **telemetry,
        "requested_concepts": len(request.concept_ids),
        "resolved_concepts": len(terms),
        "edges_seen": len(edges),
        "edges_returned": len(live_edges),
        "conflicts": [*mapping_events, *constraint_events],
        "suppressed_adaptive": [
            {"id": row.get("mapping_id") or row.get("constraint_id"), "kind": kind}
            for kind, rows in (("mapping", suppressed_maps), ("constraint", suppressed_rules))
            for row in rows
        ],
        "adaptive_union": sorted(
            term.term_id for term in terms if term.provenance == "authoritative+adaptive_verified"
        ),
    }
    payload: dict[str, Any] = {
        "version": scope.ontology_ver,
        "slice": scope.slice.payload(),
        "terms": [term.summary().model_dump() for term in terms],
        "relations": [edge.model_dump() for edge in live_edges],
        "mappings": (
            [detail_payload(row, identifier="mapping_id", publishable=publishable) for row in [*auth_maps, *kept_maps]]
            if request.include_mappings
            else []
        ),
        "constraints": (
            [detail_payload(row, identifier="constraint_id", publishable=publishable) for row in [*auth_rules, *kept_rules]]
            if request.include_constraints
            else []
        ),
        "evidence": [detail_payload(row, identifier="evidence_id", publishable=publishable) for row in live_evidences],
        "requested": {"concept_ids": list(request.concept_ids), "depth": telemetry.get("depth_applied", request.depth)},
        "telemetry": full_telemetry,
    }
    ceiling = TOKEN_CEILINGS["resolve"]
    truncated = False
    while count_tokens(payload) > ceiling:
        for section in ("relations", "evidence", "constraints", "mappings"):
            if payload[section]:
                payload[section].pop()
                truncated = True
                break
        else:
            break
    if truncated:
        payload["telemetry"] = {**full_telemetry, "truncated": True}
    return ResolveResult(**payload)


# --------------------------------------------------------------------------- #
# Adapter: the versioned seed document, read in memory
# --------------------------------------------------------------------------- #


class SeedOntology:
    """In-memory adapter over the expanded seed — the DB-free twin of the read interface."""

    def __init__(self, rows: OntologyRows) -> None:
        self.rows = rows
        self._release = Release(
            ontology_ver=rows.ontology_version,
            release_bundle_id="R_demo",
            superseded_ver=rows.superseded_version,
        )

    @property
    def release(self) -> Release:
        return self._release

    def _live(self, table: str, scope: Scope) -> list[dict[str, Any]]:
        return [
            row
            for row in getattr(self.rows, table)
            if visible_in(row, scope, as_of=scope.slice.as_of, known_at=scope.slice.known_at)
        ]

    def manifest(self, scope: Scope) -> ManifestResult:
        merged = merge_concepts(self._live("terms", scope))
        domains = [
            {"id": domain["id"], "label": domain.get("label", domain["id"])}
            for domain in self.rows.domains
            if scope.may_read(domain["id"])
        ]
        granted = {domain["id"] for domain in domains}
        kinds = [
            {"id": kind, "label": kind_label(kind)}
            for kind in ENTITY_KIND_ORDER
            if any(item.domain in granted and item.kind == kind for item in merged.values())
        ]
        ranked = sorted(
            (item for item in merged.values() if item.domain in granted and item.kind == "business_metric"),
            key=lambda item: (
                FeaturedMetrics.index(item.term_id) if item.term_id in FeaturedMetrics else len(FeaturedMetrics),
                item.term_id,
            ),
        )
        # ``relations`` follows the whole-graph rule, not the row rule: an edge whose far
        # endpoint the caller cannot read would otherwise leak how much structure sits
        # outside the grant, which is exactly the statistics bypass the read interface closes.
        readable_terms = set(merged)
        authorized_relations = [
            row
            for row in self._live("relations", scope)
            if row["source_id"] in readable_terms and row["target_id"] in readable_terms
        ]
        base: dict[str, Any] = {
            "version": scope.ontology_ver,
            "slice": scope.slice.payload(),
            "domains": domains,
            "kinds": kinds,
            "counts": {
                "concepts": len(merged),
                "domains": len(domains),
                "relations": len(authorized_relations),
                **{table: len(self._live(table, scope)) for table in ("mappings", "constraints", "evidences")},
            },
            "protocol": {
                "ceilings": dict(TOKEN_CEILINGS),
                "tokenizer": "demo-tokens-v1",
                "tools": ["get_ontology_manifest", "browse_semantics", "resolve_semantics"],
                "transport": "streamable-http",
                "adapter": "seed",
            },
        }
        featured, _ = fit_list_budget(
            base,
            ranked,
            field_name="featured",
            ceiling=TOKEN_CEILINGS["manifest"],
            render=lambda item: item.summary().model_dump(),
        )
        return ManifestResult(**base, featured=[item.summary() for item in featured])

    def browse(
        self,
        scope: Scope,
        *,
        query: str,
        limit: int,
        domain: str | None,
        kind: str | None,
    ) -> BrowseResult:
        if not normalize(query):
            raise InvalidFilter("browse 需要一个非空查询词。")
        candidates = self._live("terms", scope)
        if domain is not None:
            if not scope.may_read(domain):
                raise InvalidFilter(f"业务域 {domain} 不在授权目录内。")
            candidates = [row for row in candidates if row["business_domain"] == domain]
        if kind is not None:
            if kind not in ENTITY_KIND_ORDER:
                raise InvalidFilter(f"实体类别 {kind} 不在元模型内。")
            candidates = [row for row in candidates if row["entity_kind"] == kind]
        ranked, legs = fuse_candidates(candidates, query)
        items = list(ranked.values())
        base: dict[str, Any] = {
            "version": scope.ontology_ver,
            "slice": scope.slice.payload(),
            "query": query,
            "applied_filters": {
                "limit": limit,
                "domain": domain,
                "kind": kind,
                "fusion": f"weighted-rrf(k={RRF_K})",
                "legs": {name: len(order) for name, order in legs.items()},
            },
        }
        kept, _ = fit_list_budget(
            base,
            items[:limit],
            field_name="results",
            ceiling=TOKEN_CEILINGS["browse"],
            render=lambda item: item.summary().model_dump(),
        )
        return BrowseResult(
            **base,
            results=[item.summary() for item in kept],
            matched=len(items),
            truncated=len(items) > len(kept),
        )

    def resolve(self, scope: Scope, request: ResolveRequest) -> ResolveResult:
        depth = min(request.depth, MAX_DEPTH)
        terms = self._live("terms", scope)
        merged = merge_concepts(terms)
        seeds = [term_id for term_id in request.concept_ids if term_id in merged]
        excluded = [term_id for term_id in request.concept_ids if term_id not in merged]
        if not seeds:
            raise TargetUnavailable("请求的概念在当前授权与时间切片下均不可读。")
        edges, blocked = self._traverse(terms, scope, seeds, depth)
        record_graph_trim(scope, seeds, blocked)
        live_mappings = self._live("mappings", scope)
        live_constraints = self._live("constraints", scope)
        live_evidences = self._live("evidences", scope)
        reached = set(seeds) | {side for edge in edges for side in (edge["source_id"], edge["target_id"])}
        return assemble_resolve(
            scope=scope,
            request=request,
            merged=merged,
            reachable=sorted(reached & set(merged)),
            edges=edges,
            mappings=live_mappings,
            constraints=live_constraints,
            evidences=live_evidences,
            publishable=frozenset(
                set(merged)
                | {row["mapping_id"] for row in live_mappings}
                | {row["constraint_id"] for row in live_constraints}
                | {row["evidence_id"] for row in live_evidences}
            ),
            telemetry={
                "excluded_concepts": excluded,
                "depth_applied": depth,
                "cycle_guard": "visited-set",
                "adapter": "seed",
            },
        )

    def _traverse(
        self,
        terms: Sequence[dict[str, Any]],
        scope: Scope,
        seeds: Sequence[str],
        depth: int,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Undirected breadth-first expansion with a visited set: the cycle guard.

        An edge is only followed when *both* endpoints are readable, so an
        unauthorized neighbor cannot be probed through the graph leg even when the
        edge row itself sits in a granted domain.  The blocked rows leave this method
        only toward :func:`record_graph_trim`: they are server-side diagnostics, never
        part of the response.
        """
        readable = {row["term_id"] for row in terms}
        relations = self._live("relations", scope)
        visited = set(seeds)
        frontier = set(seeds)
        edges: list[dict[str, Any]] = []
        blocked: list[dict[str, Any]] = []
        seen: set[str] = set()
        for hop in range(depth):
            if not frontier:
                break
            nxt: set[str] = set()
            for row in relations:
                if not ({row["source_id"], row["target_id"]} & frontier):
                    continue
                if row["relation_id"] in seen:
                    continue
                seen.add(row["relation_id"])
                if not (row["source_id"] in readable and row["target_id"] in readable):
                    blocked.append({"relation_id": row["relation_id"], "hop": hop + 1, "reason": "endpoint_not_visible"})
                    continue
                edges.append(row)
                for side in (row["source_id"], row["target_id"]):
                    if side not in visited:
                        visited.add(side)
                        nxt.add(side)
            frontier = nxt
        return edges, blocked

    def stats(self) -> dict[str, Any]:
        return {**self.rows.counts(), "binding": binding_report(self.rows)}
