"""PostgreSQL 17 adapter: the shared read interface behind real roles, real RLS, real indexes.

Same three reads as :class:`~agent_ontology_rsi.ontology.reader.SeedOntology`, and the
fusion / dual-track merge / token-budget steps are *imported* from that module instead
of restated, so the only thing that differs between adapters is where rows come from.
Authorization is split on purpose:

* tenant, business domain and ACL tags are enforced by the row-level-security policies
  from migration ``0005`` — the connection is a ``demo_ontology`` session carrying the
  scope GUCs, so no query text can widen the scope;
* the two time windows (``valid_period @> as_of`` and ``created_at <= known_at``) are
  ordinary statement parameters, never GUCs: any session can ``set_config`` a
  two-part custom parameter, so a moment living in a GUC would hand the slice decision
  to the reader, which is the hole migration 0004 closed for D02 reports.

The pool is deliberately small and explicit: one transaction per read, identity applied
with ``set_config(..., is_local => true)``, and a guaranteed transaction end before the
connection goes back, so a scope cannot outlive its own request even when the query
raised.  :meth:`OntologyPool.residual_identity` is the probe the verify entry runs.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any, Iterator

from .contracts import (
    BrowseResult,
    InvalidFilter,
    ManifestResult,
    MAX_DEPTH,
    ResolveRequest,
    ResolveResult,
    Scope,
    TargetUnavailable,
    TOKEN_CEILINGS,
)
from .reader import (
    ENTITY_KIND_ORDER,
    FeaturedMetrics,
    LEG_LIMIT,
    RRF_K,
    VECTOR_FLOOR,
    SeedOntology,
    assemble_resolve,
    fit_list_budget,
    fuse_rrf,
    merge_concepts,
    normalize,
    rank_order,
    record_graph_trim,
)
from .scope import Release
from .seed import OntologyRows, embedding_for, embedding_literal, kind_label

CONTENT_TABLES = ("term", "relation", "mapping", "constraint_rule", "evidence")

def _window(alias: str = "") -> str:
    """The bitemporal gate every content read carries, shared by every statement below so
    that "closed-open business window" and "known at" mean one thing in this module.

    ``expired_at`` is a *system-time* marker, not a business validity end: a row superseded on
    2026-06-01 was still what the enterprise knew on 2026-01-15.  Comparing it against the
    caller's ``known_at`` (instead of demanding NULL) is what makes the documented knowledge-lag
    slice reproducible, and it is the same rule ``seed.visible_in`` applies in memory.
    """
    prefix = f"{alias}." if alias else ""
    return (
        f"({prefix}expired_at IS NULL OR {prefix}expired_at > %(known_at)s)"
        f" AND {prefix}created_at <= %(known_at)s"
        f" AND {prefix}valid_period @> %(as_of)s"
    )


BITEMPORAL_WINDOW = _window()

# Every term read names the fields the shared read rules consume instead of using ``to_jsonb(t)``:
# the 384-dimensional embedding is only ever needed server-side by the vector leg, and shipping it
# for the whole scope was most of the manifest and resolve latency.
_TERM_JSON = (
    "jsonb_build_object("
    "'term_id', t.term_id, 'name', t.name, 'aliases', t.aliases,"
    " 'business_domain', t.business_domain, 'entity_kind', t.entity_kind,"
    " 'description', t.description, 'track', t.track,"
    " 'governance_tier', t.governance_tier, 'owner_role', t.owner_role)"
)


class OntologyPool:
    """Request-scoped sessions that provably never keep an identity between borrows."""

    def __init__(self, database_url: str, *, max_idle: int = 4) -> None:
        self._database_url = database_url
        self._max_idle = max_idle
        self._idle: list[Any] = []
        self._closed = False
        self.created = 0
        self.reused = 0
        self.pids: list[int] = []

    @contextmanager
    def borrow(self, scope: Scope | None = None) -> Iterator[Any]:
        import psycopg
        from psycopg import pq
        from psycopg.rows import dict_row

        connection = self._idle.pop() if self._idle else None
        if connection is None or connection.closed:
            connection = psycopg.connect(
                self._database_url,
                connect_timeout=5,
                row_factory=dict_row,
            )
            self.created += 1
        else:
            self.reused += 1
        if len(self.pids) < 256 and connection.info.backend_pid:
            self.pids.append(int(connection.info.backend_pid))
        try:
            if scope is not None:
                # autocommit is off, so this first statement opens the transaction that
                # every is_local setting below belongs to.
                for name, value in scope.as_guc().items():
                    connection.execute("SELECT set_config(%s, %s, true)", (name, value))
            yield connection
        except BaseException:
            if connection.info.transaction_status != pq.TransactionStatus.IDLE:
                connection.rollback()
            raise
        finally:
            # Ending the transaction is what discards the identity; doing it in the
            # finally block means a cancellation mid-query cannot leak it either.
            if connection.info.transaction_status != pq.TransactionStatus.IDLE:
                connection.rollback()
            if self._closed or len(self._idle) >= self._max_idle or connection.closed:
                connection.close()
            else:
                self._idle.append(connection)

    def residual_identity(self) -> dict[str, Any]:
        """What a returned session still holds: no usable identity, and therefore no readable row.

        The GUC readback alone is not the proof.  Once a custom two-part parameter has been set
        in a session, PostgreSQL keeps a placeholder for it, so ``current_setting(name, true)``
        reports the empty string instead of NULL after the local setting is discarded — both
        spell "no identity".  The claim that cannot be argued with is the second column: a
        session that served one tenant and was handed back must read *zero* content rows under
        the fail-closed policies, which is exactly what a leaked identity would prevent.
        """
        with self.borrow(None) as connection:
            row = connection.execute(
                "SELECT current_setting('app.ontology_tenant', true) AS tenant,"
                " current_setting('app.ontology_domains', true) AS domains,"
                " current_setting('app.ontology_ver', true) AS ver,"
                " current_setting('app.ontology_acl_tags', true) AS acl,"
                " (SELECT count(*) FROM ontology.term) AS readable_terms"
            ).fetchone()
            connection.rollback()
        return dict(row)

    def stats(self) -> dict[str, Any]:
        distinct = sorted(set(self.pids))
        return {
            "created": self.created,
            "reused": self.reused,
            "idle": len(self._idle),
            "borrows": len(self.pids),
            "distinct_backends": len(distinct),
        }

    def close(self) -> None:
        self._closed = True
        for connection in self._idle:
            connection.close()
        self._idle.clear()


# --------------------------------------------------------------------------- #
# Loading the versioned asset
# --------------------------------------------------------------------------- #


def _period(row: dict[str, Any]) -> str:
    lower = row["valid_from"].isoformat()
    upper = row["valid_to"].isoformat() if row["valid_to"] else "infinity"
    return f"[{lower},{upper})"


def _pick(row: dict[str, Any], *keys: str) -> dict[str, Any]:
    return {key: row.get(key) for key in keys}


def _insert_many(connection: Any, sql: str, rows: list[dict[str, Any]]) -> None:
    """psycopg3 puts executemany on the cursor, not the connection."""
    if not rows:
        return
    with connection.cursor() as cursor:
        cursor.executemany(sql, rows)


def seed_ontology(connection: Any, rows: OntologyRows) -> dict[str, int]:
    """Rewrite the ontology schema from the versioned document: same input, same tables.

    Delete-then-insert (rather than upsert) is what makes the load idempotent *and*
    reaps rows a newer document dropped.  It runs under the migration identity, the
    only role that can write: the reader role holds SELECT and the content tables carry
    no INSERT policy at all, so a page identity cannot reach this path even if it
    obtained a connection.
    """
    for table in CONTENT_TABLES + ("concept", "release", "domain", "tenant"):
        connection.execute(f"DELETE FROM ontology.{table}")
    _insert_many(connection,
        "INSERT INTO ontology.tenant (tenant_id, label) VALUES (%(tenant_id)s, %(label)s)",
        [{"tenant_id": item["id"], "label": item["label"]} for item in rows.tenants],
    )
    _insert_many(connection,
        "INSERT INTO ontology.domain (code, label) VALUES (%(code)s, %(label)s)",
        [{"code": item["id"], "label": item["label"]} for item in rows.domains],
    )
    # Exactly one current version, guarded by a partial unique index: the read side has
    # no version parameter at all, so this row is the only way a version can be chosen.
    _insert_many(connection,
        "INSERT INTO ontology.release (ontology_ver, status, release_bundle_id) "
        "VALUES (%(ver)s, %(status)s, %(bundle)s)",
        [
            {"ver": rows.ontology_version, "status": "current", "bundle": "R_demo"},
            {"ver": rows.superseded_version, "status": "superseded", "bundle": None},
        ],
    )
    # One identity row per concept, not per track: an authoritative and an adaptive row
    # describe the same concept, and a mismatch between them is caught below by the
    # primary key rather than silently creating two identities.
    concepts: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in rows.terms:
        key = (row["tenant_id"], row["ontology_ver"], row["term_id"])
        if key in concepts and row["track"] != "authoritative":
            continue
        concepts[key] = _pick(row, "tenant_id", "ontology_ver", "term_id", "business_domain", "entity_kind")
    _insert_many(connection,
        "INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind) "
        "VALUES (%(tenant_id)s, %(ontology_ver)s, %(term_id)s, %(business_domain)s, %(entity_kind)s)",
        list(concepts.values()),
    )
    _insert_many(connection,
        "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases, "
        "entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding, valid_period, "
        "created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s, %(term_id)s, %(business_domain)s, "
        "%(name)s, %(aliases)s, %(entity_kind)s, %(description)s, %(track)s, %(governance_tier)s, "
        "%(owner_role)s, %(acl_tags)s, %(embedding)s::vector, %(valid_period)s::tstzrange, "
        "%(created_at)s, %(expired_at)s)",
        [
            {
                **_pick(
                    row,
                    "tenant_id",
                    "ontology_ver",
                    "term_id",
                    "business_domain",
                    "name",
                    "entity_kind",
                    "description",
                    "track",
                    "governance_tier",
                    "owner_role",
                    "acl_tags",
                ),
                # ``track`` is both a column and an overloaded word; aliases must be a
                # real text[] so the GIN index and the = ANY leg see an array, not a str.
                "aliases": list(row.get("aliases") or []),
                "embedding": embedding_literal(row["embedding"]),
                "valid_period": _period(row),
                "created_at": row["created_at"],
                "expired_at": row["expired_at"],
            }
            for row in rows.terms
        ],
    )
    _insert_many(connection,
        "INSERT INTO ontology.relation (tenant_id, ontology_ver, relation_id, source_id, target_id, "
        "relation_type, label, track, business_domain, properties, evidence_ids, acl_tags, valid_period, "
        "created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s, %(relation_id)s, %(source_id)s, "
        "%(target_id)s, %(relation_type)s, %(label)s, %(track)s, %(business_domain)s, %(properties)s::jsonb, "
        "%(evidence_ids)s, %(acl_tags)s, %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
        [
            {
                **_pick(
                    row,
                    "tenant_id",
                    "ontology_ver",
                    "relation_id",
                    "source_id",
                    "target_id",
                    "relation_type",
                    "label",
                    "track",
                    "business_domain",
                    "acl_tags",
                ),
                "properties": json.dumps(row.get("properties") or {}, ensure_ascii=False),
                "evidence_ids": list(row.get("evidence_ids") or []),
                "valid_period": _period(row),
                "created_at": row["created_at"],
                "expired_at": row["expired_at"],
            }
            for row in rows.relations
        ],
    )
    _insert_many(connection,
        "INSERT INTO ontology.mapping (tenant_id, ontology_ver, mapping_id, term_id, business_domain, "
        "source_type, physical_ref, aggregation_expr, join_paths, grain, priority, title, description, track, "
        "evidence_ids, acl_tags, valid_period, created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s, "
        "%(mapping_id)s, %(term_id)s, %(business_domain)s, %(source_type)s, %(physical_ref)s, "
        "%(aggregation_expr)s, %(join_paths)s::jsonb, %(grain)s, %(priority)s, %(title)s, %(description)s, "
        "%(track)s, %(evidence_ids)s, %(acl_tags)s, %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
        [
            {
                **_pick(
                    row,
                    "tenant_id",
                    "ontology_ver",
                    "mapping_id",
                    "term_id",
                    "business_domain",
                    "source_type",
                    "grain",
                    "priority",
                    "track",
                    "acl_tags",
                ),
                "physical_ref": row.get("physical_ref") or "",
                "aggregation_expr": row.get("aggregation_expr"),
                "join_paths": json.dumps(row.get("join_paths") or [], ensure_ascii=False),
                "title": row.get("title") or row["mapping_id"],
                "description": row.get("description") or "",
                "evidence_ids": list(row.get("evidence_ids") or []),
                "valid_period": _period(row),
                "created_at": row["created_at"],
                "expired_at": row["expired_at"],
            }
            for row in rows.mappings
        ],
    )
    _insert_many(connection,
        "INSERT INTO ontology.constraint_rule (tenant_id, ontology_ver, constraint_id, business_domain, "
        "target_ids, constraint_type, natural_language_rule, executable_predicate, severity, priority, title, "
        "description, track, evidence_ids, acl_tags, valid_period, created_at, expired_at) VALUES "
        "(%(tenant_id)s, %(ontology_ver)s, %(constraint_id)s, %(business_domain)s, %(target_ids)s, "
        "%(constraint_type)s, %(natural_language_rule)s, %(executable_predicate)s, %(severity)s, %(priority)s, "
        "%(title)s, %(description)s, %(track)s, %(evidence_ids)s, %(acl_tags)s, "
        "%(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
        [
            {
                **_pick(
                    row,
                    "tenant_id",
                    "ontology_ver",
                    "constraint_id",
                    "business_domain",
                    "constraint_type",
                    "natural_language_rule",
                    "executable_predicate",
                    "severity",
                    "priority",
                    "track",
                    "acl_tags",
                ),
                "target_ids": list(row.get("target_ids") or []),
                "title": row.get("title") or row["constraint_id"],
                "description": row.get("description") or "",
                "evidence_ids": list(row.get("evidence_ids") or []),
                "valid_period": _period(row),
                "created_at": row["created_at"],
                "expired_at": row["expired_at"],
            }
            for row in rows.constraints
        ],
    )
    _insert_many(connection,
        "INSERT INTO ontology.evidence (tenant_id, ontology_ver, evidence_id, business_domain, target_ids, "
        "evidence_type, title, description, source_uri, probe_query, observed_sample, verified_at, ttl_days, "
        "verifier, acl_tags, valid_period, created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s, "
        "%(evidence_id)s, %(business_domain)s, %(target_ids)s, %(evidence_type)s, %(title)s, %(description)s, "
        "%(source_uri)s, %(probe_query)s, %(observed_sample)s::jsonb, %(verified_at)s, %(ttl_days)s, "
        "%(verifier)s, %(acl_tags)s, %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
        [
            {
                **_pick(
                    row,
                    "tenant_id",
                    "ontology_ver",
                    "evidence_id",
                    "business_domain",
                    "evidence_type",
                    "title",
                    "description",
                    "source_uri",
                    "probe_query",
                    "verifier",
                    "acl_tags",
                ),
                "target_ids": list(row.get("target_ids") or []),
                "observed_sample": json.dumps(row["observed_sample"], ensure_ascii=False)
                if row.get("observed_sample") is not None
                else None,
                "verified_at": row.get("verified_at") or row["created_at"],
                "ttl_days": int(row.get("ttl_days") or 30),
                "valid_period": _period(row),
                "created_at": row["created_at"],
                "expired_at": row["expired_at"],
            }
            for row in rows.evidences
        ],
    )
    return {
        table: int(connection.execute(f"SELECT count(*) AS n FROM ontology.{table}").fetchone()["n"])
        for table in CONTENT_TABLES
    }


# --------------------------------------------------------------------------- #
# Adapter
# --------------------------------------------------------------------------- #

# One statement, three retrieval signals: whole-name / whole-alias equality, pg_trgm
# similarity over the concatenated search text, and pgvector cosine distance through the
# hnsw index with a similarity floor.  Each leg is truncated in SQL, the ranks are fused
# in Python by the shared rule, so both adapters vote the same way.
_LEGS_SQL = f"""
WITH live AS (
    SELECT term_id, name, aliases,
           ontology.search_term(name, aliases) AS search,
           embedding
    FROM ontology.term
    WHERE {BITEMPORAL_WINDOW}
      AND (%(domain)s::text IS NULL OR business_domain = %(domain)s)
      AND (%(kind)s::text IS NULL OR entity_kind = %(kind)s)
),
exact AS (
    SELECT 0.0::double precision AS key, term_id FROM live
    WHERE lower(name) = %(needle)s
       OR %(needle)s = ANY (SELECT lower(alias) FROM unnest(aliases) AS alias)
    ORDER BY term_id
    LIMIT %(leg)s
),
trigram AS (
    -- ``key`` ascending is always "better first", which is the one convention that lets
    -- three differently-scaled signals share a merge: -similarity for trigrams, cosine
    -- distance for vectors, a constant for a leg that has no score to begin with.
    SELECT -similarity(search, %(needle)s) AS key, term_id FROM live
    WHERE similarity(search, %(needle)s) > 0
    ORDER BY similarity(search, %(needle)s) DESC, term_id
    LIMIT %(leg)s
),
nearest AS (
    SELECT (embedding <=> %(vector)s::vector) AS key, term_id FROM live
    WHERE 1 - (embedding <=> %(vector)s::vector) >= %(floor)s
    ORDER BY embedding <=> %(vector)s::vector, term_id
    LIMIT %(leg)s
)
SELECT 'exact'::text AS leg, key, term_id FROM exact
UNION ALL SELECT 'trigram', key, term_id FROM trigram
UNION ALL SELECT 'vector', key, term_id FROM nearest
ORDER BY leg, key, term_id
"""


class PostgresOntology:
    """The deployed adapter: one scope, one transaction, one identity per read."""

    def __init__(self, pool: OntologyPool) -> None:
        self.pool = pool
        self._release: Release | None = None

    @property
    def release(self) -> Release:
        """The version anchor, read from the single ``status = 'current'`` row.

        Deliberately fetched on a scope-less session: ``ontology.release`` has no row
        level policy because it is not tenant data, it is the pointer that says which
        tenant data exists.  Nothing on this path takes a version from a request.
        """
        if self._release is None:
            with self.pool.borrow(None) as connection:
                rows = connection.execute(
                    "SELECT ontology_ver, status, release_bundle_id FROM ontology.release"
                ).fetchall()
                connection.rollback()
            current = next((row for row in rows if row["status"] == "current"), None)
            if current is None:
                raise InvalidFilter("本体没有当前版本锚点，请先执行 bootstrap。")
            superseded = next((row["ontology_ver"] for row in rows if row["status"] == "superseded"), "")
            self._release = Release(
                ontology_ver=current["ontology_ver"],
                release_bundle_id=current["release_bundle_id"] or "R_demo",
                superseded_ver=superseded,
            )
        return self._release

    def _read(self, scope: Scope, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        with self.pool.borrow(scope) as connection:
            rows = [dict(row) for row in connection.execute(sql, params).fetchall()]
            connection.commit()
        return rows

    @staticmethod
    def _window(scope: Scope, **extra: Any) -> dict[str, Any]:
        return {
            "as_of": scope.slice.as_of,
            "known_at": scope.slice.known_at,
            **extra,
        }

    def manifest(self, scope: Scope) -> ManifestResult:
        params = self._window(scope)
        terms = [row["row"] for row in self._read(
            scope, f"SELECT {_TERM_JSON} AS row FROM ontology.term t WHERE {BITEMPORAL_WINDOW}", params
        )]
        merged = merge_concepts(terms)
        catalog = self._read(scope, "SELECT code AS id, label FROM ontology.domain ORDER BY code", {})
        domains = [entry for entry in catalog if scope.may_read(entry["id"])]
        granted = {entry["id"] for entry in domains}
        kinds = [
            {"id": kind, "label": kind_label(kind)}
            for kind in ENTITY_KIND_ORDER
            if any(item.domain in granted and item.kind == kind for item in merged.values())
        ]
        counts = self._read(
            scope,
            # The relations leg follows the whole-graph rule (both endpoints readable), not
            # the row rule: counting an edge whose far endpoint sits outside the grant would
            # leak the size of the structure the caller may not see.
            f"SELECT 'relations' AS key, count(*)::int AS n FROM ontology.relation r"
            f" WHERE {_window('r')}"
            f" AND EXISTS (SELECT 1 FROM ontology.term a WHERE a.term_id = r.source_id AND {_window('a')})"
            f" AND EXISTS (SELECT 1 FROM ontology.term b WHERE b.term_id = r.target_id AND {_window('b')})"
            f" UNION ALL SELECT 'mappings', count(*)::int FROM ontology.mapping WHERE {BITEMPORAL_WINDOW}"
            f" UNION ALL SELECT 'constraints', count(*)::int FROM ontology.constraint_rule WHERE {BITEMPORAL_WINDOW}"
            f" UNION ALL SELECT 'evidences', count(*)::int FROM ontology.evidence WHERE {BITEMPORAL_WINDOW}",
            params,
        )
        ranked = sorted(
            (item for item in merged.values() if item.domain in granted and item.kind == "business_metric"),
            key=lambda item: (
                FeaturedMetrics.index(item.term_id) if item.term_id in FeaturedMetrics else len(FeaturedMetrics),
                item.term_id,
            ),
        )
        base: dict[str, Any] = {
            "version": scope.ontology_ver,
            "slice": scope.slice.payload(),
            "domains": domains,
            "kinds": kinds,
            "counts": {
                "concepts": len(merged),
                "domains": len(domains),
                **{row["key"]: row["n"] for row in counts},
            },
            "protocol": {
                "ceilings": dict(TOKEN_CEILINGS),
                "tokenizer": "demo-tokens-v1",
                "tools": ["get_ontology_manifest", "browse_semantics", "resolve_semantics"],
                "transport": "streamable-http",
                "adapter": "postgres",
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
        needle = normalize(query)
        if not needle:
            raise InvalidFilter("browse 需要一个非空查询词。")
        if domain is not None:
            if not scope.may_read(domain):
                raise InvalidFilter(f"业务域 {domain} 不在授权目录内。")
        if kind is not None and kind not in ENTITY_KIND_ORDER:
            raise InvalidFilter(f"实体类别 {kind} 不在元模型内。")
        params = self._window(
            scope,
            needle=needle,
            vector=embedding_literal(embedding_for(needle)),
            floor=VECTOR_FLOOR,
            leg=LEG_LIMIT,
            domain=domain,
            kind=kind,
        )
        scored: dict[str, list[tuple[float, str]]] = {"exact": [], "trigram": [], "vector": []}
        for entry in self._read(scope, _LEGS_SQL, params):
            scored[entry["leg"]].append((float(entry["key"]), entry["term_id"]))
        # Same tie-break the in-memory legs use, so the vote sees an identical ordering.
        legs = {
            name: [term_id for _, term_id in sorted(order, key=lambda pair: (pair[0], pair[1]))]
            for name, order in scored.items()
        }
        weights = fuse_rrf([(name, legs[name]) for name in ("exact", "trigram", "vector")])
        ordered_ids = rank_order(weights)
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
        if not ordered_ids:
            return BrowseResult(
                **base, results=[], matched=0, truncated=False
            )
        rows = [
            row["row"]
            for row in self._read(
                scope,
                f"SELECT {_TERM_JSON} AS row FROM ontology.term t WHERE {BITEMPORAL_WINDOW} AND t.term_id = ANY(%(ids)s)",
                {**params, "ids": ordered_ids},
            )
        ]
        merged = merge_concepts(rows)
        # Re-normalize with the same vote the in-memory adapter produces: the fused score
        # of the top hit becomes 1.0 and everything else is relative to it.
        best = max(weights.values()) if weights else 1.0
        items = []
        for term_id in ordered_ids:
            item = merged.get(term_id)
            if item is not None:
                item.score = round(weights[term_id] / best, 6)
                items.append(item)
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
        params = self._window(scope, ids=list(request.concept_ids))
        seeds = [
            row["term_id"]
            for row in self._read(
                scope,
                f"SELECT DISTINCT term_id FROM ontology.term WHERE {BITEMPORAL_WINDOW} AND term_id = ANY(%(ids)s)"
                " ORDER BY term_id",
                params,
            )
        ]
        if not seeds:
            raise TargetUnavailable("请求的概念在当前授权与时间切片下均不可读。")
        reached = self._reach(scope, {**params, "ids": seeds, "depth": depth})
        reachable = sorted(reached)
        edges = self._read(
            scope,
            f"""
            SELECT relation_id, source_id, target_id, relation_type, label, track
            FROM ontology.relation
            WHERE {BITEMPORAL_WINDOW} AND source_id = ANY(%(reached)s) AND target_id = ANY(%(reached)s)
            ORDER BY relation_id
            """,
            {**params, "reached": reachable},
        )
        blocked = self._read(
            scope,
            f"""
            SELECT e.relation_id, e.source_id, e.target_id
            FROM ontology.relation e
            WHERE {_window("e")}
              AND (e.source_id = ANY(%(reached)s) OR e.target_id = ANY(%(reached)s))
              AND NOT (
                  EXISTS (SELECT 1 FROM ontology.term a WHERE a.term_id = e.source_id AND {_window("a")})
              AND EXISTS (SELECT 1 FROM ontology.term b WHERE b.term_id = e.target_id AND {_window("b")})
              )
            ORDER BY e.relation_id
            """,
            {**params, "reached": reachable},
        )
        # The blocked edges are whole-graph refusals: they leave this method only toward
        # ``record_graph_trim`` (server log), never toward the response.  ``hop`` is the
        # expansion round that met the blocked edge, derived from the depth of the endpoint
        # the caller *can* see — the same fact the in-memory walk records.
        record_graph_trim(
            scope,
            seeds,
            [
                {
                    "relation_id": row["relation_id"],
                    "hop": min(
                        (reached[side] for side in (row["source_id"], row["target_id"]) if side in reached),
                        default=depth,
                    )
                    + 1,
                    "reason": "endpoint_not_visible",
                }
                for row in blocked
            ],
        )
        bindings = self._read(
            scope,
            f"""
            SELECT 'mapping'::text AS kind, to_jsonb(m) AS row FROM ontology.mapping m
                WHERE {BITEMPORAL_WINDOW} AND m.term_id = ANY(%(reached)s)
            UNION ALL
            SELECT 'constraint', to_jsonb(c) FROM ontology.constraint_rule c
                WHERE {BITEMPORAL_WINDOW} AND c.target_ids && %(reached)s
            ORDER BY 1, 2
            """,
            {**params, "reached": reachable},
        )
        mappings = [row["row"] for row in bindings if row["kind"] == "mapping"]
        constraints = [row["row"] for row in bindings if row["kind"] == "constraint"]
        # Evidence points at *assets*, not concepts: its target_ids carry mapping and rule
        # identifiers, so anchoring on the concept closure alone would return nothing.  The
        # anchor set below is already RLS-filtered, which is how "evidence only travels with a
        # visible asset" is enforced without a second authorization check in Python.
        anchors = reachable + [row["mapping_id"] for row in mappings] + [
            row["constraint_id"] for row in constraints
        ]
        evidences = (
            [
                row["row"]
                for row in self._read(
                    scope,
                    f"SELECT to_jsonb(v) AS row FROM ontology.evidence v WHERE {BITEMPORAL_WINDOW}"
                    " AND v.target_ids && %(anchors)s ORDER BY v.evidence_id",
                    {**params, "anchors": anchors},
                )
            ]
            if request.include_evidence
            else []
        )
        terms = [
            row["row"]
            for row in self._read(
                scope,
                f"SELECT {_TERM_JSON} AS row FROM ontology.term t WHERE {BITEMPORAL_WINDOW} AND t.term_id = ANY(%(reached)s)",
                {**params, "reached": reachable},
            )
        ]
        # The caller's read set under RLS, one row per publishable id: every identifier that
        # may still appear in a reference list of this response.  Fetching it here — instead
        # of widening the closure queries — keeps the filter and the rows it gates one scope.
        publishable = frozenset(
            row["id"]
            for row in self._read(
                scope,
                f"SELECT term_id AS id FROM ontology.term t WHERE {BITEMPORAL_WINDOW}"
                f" UNION SELECT mapping_id FROM ontology.mapping WHERE {BITEMPORAL_WINDOW}"
                f" UNION SELECT constraint_id FROM ontology.constraint_rule WHERE {BITEMPORAL_WINDOW}"
                f" UNION SELECT evidence_id FROM ontology.evidence WHERE {BITEMPORAL_WINDOW}",
                params,
            )
        )
        return assemble_resolve(
            scope=scope,
            request=request,
            merged=merge_concepts(terms),
            reachable=reachable,
            edges=edges,
            mappings=mappings,
            constraints=constraints,
            evidences=evidences,
            publishable=publishable,
            telemetry={
                "excluded_concepts": [term_id for term_id in request.concept_ids if term_id not in set(seeds)],
                "depth_applied": depth,
                "cycle_guard": "WITH RECURSIVE ... CYCLE",
                "adapter": "postgres",
            },
        )

    def _reach(self, scope: Scope, params: dict[str, Any]) -> dict[str, int]:
        """Depth-bounded undirected neighborhood as ``{concept: minimum hop}``.

        The ``CYCLE`` clause is the guard: PostgreSQL marks a row that would revisit a
        concept already on the path and stops expanding it, so the seed asset's
        ``A -> B -> A`` derivation loop terminates instead of hanging.  Expansion only
        crosses an edge when the far endpoint is itself readable, which row level
        security decides per session — an unauthorized neighbor cannot be probed through
        the graph leg even when the edge row sits in a granted domain.
        """
        rows = self._read(
            scope,
            f"""
            WITH RECURSIVE anchor AS (
                SELECT DISTINCT term_id FROM ontology.term
                WHERE {BITEMPORAL_WINDOW} AND term_id = ANY(%(ids)s)
            ),
            walk (term_id, depth) AS (
                SELECT term_id, 0 FROM anchor
                UNION ALL
                SELECT step.next_id, walk.depth + 1
                FROM walk
                JOIN LATERAL (
                    SELECT e.target_id AS next_id FROM ontology.relation e
                        WHERE e.source_id = walk.term_id AND {_window("e")}
                    UNION ALL
                    SELECT e.source_id FROM ontology.relation e
                        WHERE e.target_id = walk.term_id AND {_window("e")}
                ) AS step ON EXISTS (
                    SELECT 1 FROM ontology.term visible
                    WHERE visible.term_id = step.next_id AND {_window("visible")}
                )
                WHERE walk.depth < %(depth)s
            ) CYCLE term_id SET looped USING trail
            SELECT term_id, min(depth) AS depth FROM walk WHERE looped = false GROUP BY term_id
            """,
            params,
        )
        return {row["term_id"]: int(row["depth"]) for row in rows}


def build_reader(database_url: str, rows: OntologyRows | None = None) -> SeedOntology | PostgresOntology:
    """Composition root: PostgreSQL when a reader DSN is configured, the seed document otherwise."""
    if database_url:
        return PostgresOntology(OntologyPool(database_url))
    if rows is None:
        raise InvalidFilter("本体读取既没有连接串，也没有种子资产。")
    return SeedOntology(rows)
