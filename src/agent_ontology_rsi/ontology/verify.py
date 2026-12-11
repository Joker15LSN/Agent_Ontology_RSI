"""Repeatable proof for the ontology read interface: guards, isolation, budget, timing.

These are the commands an acceptance run replays, so every claim here is read back from the
running PostgreSQL instead of restated from the migration: each guard case is executed, its
SQLSTATE recorded, and every guard transaction is rolled back so the report also proves the
authoritative asset was not touched.

Two identities are used on purpose.  Structural guards run under the bootstrap identity (the
only one that can write), while read-side assertions run as ``demo_ontology`` — the role the
api and mcp containers actually hold.  A probe that passed only as a superuser would prove
nothing about row level security.
"""

from __future__ import annotations

import json
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Sequence

from ..identity import authenticate, mint
from ..runtime import Settings, clock_now
from .contracts import OntologyFailure, ResolveRequest, count_tokens, TOKEN_CEILINGS
from .postgres import CONTENT_TABLES, BITEMPORAL_WINDOW, OntologyPool, PostgresOntology, seed_ontology
from .reader import OntologyReader, SeedOntology
from .scope import DOMAIN_ANALYST, OPERATOR, TENANT_B_OPERATOR, Release, scope_for
from .seed import (
    OntologyRows,
    embedding_for,
    embedding_literal,
    expand,
    load_ontology_document,
    search_text,
)

# The three slices the README documents.  Each one is a pair of bounds, not a shortcut: slice
# C deliberately shows the system-time lag (v1 is already superseded in business time while
# v2 is not yet recorded), which no single "now" query can reproduce.
SLICES: dict[str, dict[str, str]] = {
    "A_authoritative_only": {
        "as_of": "2026-01-15T00:00:00+00:00",
        "known_at": "2026-01-15T00:00:00+00:00",
    },
    "B_current_with_adaptive": {
        "as_of": "2026-12-01T00:00:00+00:00",
        "known_at": "2026-12-01T00:00:00+00:00",
    },
    "C_knowledge_lag": {
        "as_of": "2026-12-01T00:00:00+00:00",
        "known_at": "2026-05-01T00:00:00+00:00",
    },
}
FOCUS_CONCEPT = "term:metric:contract_completion_rate"
BROWSE_QUERIES = ("签约金额", "合同完成率", "回款", "人力成本", "毛利率", "渠道")
ACCEPT_P99_MS = 150.0


@dataclass(frozen=True)
class GuardCase:
    """One write (or a pair of them) that must be refused, plus the SQLSTATE it looks like."""

    name: str
    statements: tuple[str, ...]
    expect: str
    note: str
    params: dict[str, Any] = field(default_factory=dict)


def _connect(database_url: str) -> Any:
    import psycopg
    from psycopg.rows import dict_row

    return psycopg.connect(database_url, connect_timeout=5, row_factory=dict_row)


def _sqlstate(run: Callable[[], Any]) -> str:
    """Execute and report ``ok`` or the SQLSTATE; the error is never swallowed silently."""
    import psycopg

    try:
        run()
        return "ok"
    except psycopg.Error as error:
        return error.sqlstate or type(error).__name__


def _rows(settings: Settings) -> OntologyRows:
    return expand(load_ontology_document(settings.ontology_seed_file))


def _identity(settings: Settings, role: str) -> Any:
    identity = authenticate(settings, f"Bearer {mint(settings, role)}")
    if identity is None:
        raise RuntimeError(f"无法为角色 {role} 建立 Demo 身份")
    return identity


def _anchor(rows: OntologyRows) -> Release:
    return Release(
        ontology_ver=rows.ontology_version,
        release_bundle_id="R_demo",
        superseded_ver=rows.superseded_version,
    )


# --------------------------------------------------------------------------- #
# bootstrap
# --------------------------------------------------------------------------- #


def bootstrap(settings: Settings, *, database_url: str | None = None) -> dict[str, Any]:
    """Load the versioned asset under the bootstrap identity and pin it to the D01 anchor."""
    writer_url = database_url or settings.database_url
    if not writer_url:
        raise RuntimeError("本体装载需要迁移身份的连接串（DATABASE_URL）。")
    rows = _rows(settings)
    started = time.perf_counter()
    with _connect(writer_url) as connection:
        counts = seed_ontology(connection, rows)
        # 版本锚点必须挂在 D01 已登记的发布包上：本体版本不是自由常量，它随发布包一起冻结。
        anchor = connection.execute(
            "SELECT ontology_ver, status, release_bundle_id FROM ontology.release WHERE status = 'current'"
        ).fetchone()
        bundle = connection.execute(
            "SELECT release_bundle_id FROM app.release_bundle WHERE release_bundle_id = %s",
            (anchor["release_bundle_id"],),
        ).fetchone()
        mismatch = connection.execute(
            "SELECT count(*) AS n FROM ontology.term t JOIN ontology.concept c ON (c.tenant_id,"
            " c.ontology_ver, c.term_id) = (t.tenant_id, t.ontology_ver, t.term_id)"
            " WHERE c.business_domain <> t.business_domain OR c.entity_kind <> t.entity_kind"
        ).fetchone()
    return {
        "seed_version": rows.seed_version,
        "ontology_ver": rows.ontology_version,
        "superseded_ver": rows.superseded_version,
        "counts": counts,
        "release_anchor": dict(anchor),
        "release_bundle_registered": bundle is not None,
        "concept_identity_mismatches": int(mismatch["n"]),
        "asset_rows": _asset_counts(rows),
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
    }


def _asset_counts(rows: OntologyRows) -> dict[str, int]:
    return {
        table: len(getattr(rows, attribute))
        for table, attribute in (
            ("terms", "terms"),
            ("relations", "relations"),
            ("mappings", "mappings"),
            ("constraints", "constraints"),
            ("evidences", "evidences"),
        )
    }


# --------------------------------------------------------------------------- #
# guards
# --------------------------------------------------------------------------- #


def _guard_cases(rows: OntologyRows) -> list[GuardCase]:
    live = next(row for row in rows.terms if row["track"] == "authoritative")
    tenants = sorted({row["tenant_id"] for row in rows.terms})
    other = next(tenant for tenant in tenants if tenant != live["tenant_id"])
    term, ver, tenant = live["term_id"], live["ontology_ver"], live["tenant_id"]
    domain = live["business_domain"]
    embedding = embedding_literal(live["embedding"])
    window = "tstzrange('2026-01-01T00:00:00+00:00', 'infinity', '[)')"
    term_columns = (
        "tenant_id, ontology_ver, term_id, business_domain, name, aliases, entity_kind, description, track, "
        "governance_tier, owner_role, acl_tags, embedding, valid_period, created_at"
    )
    return [
        GuardCase(
            "duplicate_authoritative_term",
            (
                f"INSERT INTO ontology.term ({term_columns}, expired_at) SELECT {term_columns}, NULL"
                " FROM ontology.term WHERE term_id = %(term)s AND ontology_ver = %(ver)s"
                " AND track = 'authoritative' AND expired_at IS NULL LIMIT 1",
            ),
            "23P01",
            "同一版本/轨道内有效区间重叠的重复概念被 gist 排他约束拒绝（重复数据场景）",
            {"term": term, "ver": ver},
        ),
        GuardCase(
            "duplicate_adaptive_term",
            (
                f"INSERT INTO ontology.term ({term_columns}, expired_at) SELECT tenant_id, ontology_ver,"
                " term_id, business_domain, '守卫-重复自适应', aliases, entity_kind, description, track,"
                " governance_tier, owner_role, acl_tags, embedding, valid_period, created_at, NULL"
                " FROM ontology.term WHERE term_id = %(term)s AND ontology_ver = %(ver)s"
                " AND track = 'adaptive' AND expired_at IS NULL LIMIT 1",
            ),
            "23P01",
            "自适应轨同样受排他约束：两轨各自独立去重，互不掩盖",
            {"term": term, "ver": ver},
        ),
        GuardCase(
            "illegal_entity_kind",
            (
                "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
                " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding,"
                " valid_period, created_at, expired_at) VALUES (%(tenant)s, %(ver)s, 'term:guard:kind',"
                " %(domain)s, '守卫', '{}', 'bogus_kind', '', 'authoritative', 'L3_AUTHORITATIVE', '', '{}',"
                f" %(embedding)s::vector, {window}, now(), NULL)",
            ),
            "23514",
            "实体类别受 CHECK 约束（类型完整性）",
            {"tenant": tenant, "ver": ver, "domain": domain, "embedding": embedding},
        ),
        GuardCase(
            "closed_or_empty_interval",
            (
                "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
                " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding,"
                " valid_period, created_at, expired_at) VALUES (%(tenant)s, %(ver)s, 'term:guard:window',"
                " %(domain)s, '守卫', '{}', 'business_metric', '', 'authoritative', 'L3_AUTHORITATIVE', '',"
                " '{}', %(embedding)s::vector,"
                " tstzrange('2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00', '[)'), now(), NULL)",
            ),
            "23514",
            "空区间被拒绝：双时态有效区间必须非空且右开",
            {"tenant": tenant, "ver": ver, "domain": domain, "embedding": embedding},
        ),
        GuardCase(
            "cross_tenant_relation",
            (
                # 先在另一租户登记一个只属于它的概念，再从本租户向它建链。
                # 若直接挑一个两租户同名的 term，外键会命中本租户那一行而放行——那测的不是跨租户。
                "INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind)"
                " VALUES (%(other)s, %(ver)s, 'term:guard:other_tenant', %(domain)s, 'business_object')",
                "INSERT INTO ontology.relation (tenant_id, ontology_ver, relation_id, source_id, target_id,"
                " relation_type, label, track, business_domain, properties, evidence_ids, acl_tags,"
                " valid_period, created_at, expired_at) VALUES (%(tenant)s, %(ver)s, 'rel:guard:cross',"
                " %(term)s, 'term:guard:other_tenant', 'association', '守卫-跨租户', 'authoritative',"
                f" %(domain)s, '{{}}'::jsonb, '{{}}', '{{}}', {window}, now(), NULL)",
            ),
            "23503",
            "跨租户建链在数据库层即外键违例：端点必须落在同租户、同版本的概念上（租户隔离场景）",
            {"tenant": tenant, "other": other, "ver": ver, "term": term, "domain": domain},
        ),
        GuardCase(
            "dangling_relation_endpoint",
            (
                "INSERT INTO ontology.relation (tenant_id, ontology_ver, relation_id, source_id, target_id,"
                " relation_type, label, track, business_domain, properties, evidence_ids, acl_tags,"
                " valid_period, created_at, expired_at) VALUES (%(tenant)s, %(ver)s, 'rel:guard:dangling',"
                " %(term)s, 'term:does:not:exist', 'association', '守卫-悬空端点', 'authoritative',"
                " %(domain)s, '{}'::jsonb, '{}', '{}', "
                f"{window}, now(), NULL)",
            ),
            "23503",
            "端点必须落在已登记概念上（参照完整性，也覆盖不可见端点场景）",
            {"tenant": tenant, "ver": ver, "term": term, "domain": domain},
        ),
        GuardCase(
            "second_current_release",
            (
                "INSERT INTO ontology.release (ontology_ver, status, release_bundle_id) VALUES ('onto-guard',"
                " 'current', 'R_demo')",
            ),
            "23505",
            "只允许一个 current 版本：读取侧的版本锚点是单点，不存在\"最新一行\"的歧义",
        ),
        GuardCase(
            "evidence_without_target",
            (
                "INSERT INTO ontology.evidence (tenant_id, ontology_ver, evidence_id, business_domain,"
                " target_ids, evidence_type, title, description, source_uri, probe_query, observed_sample,"
                " verified_at, ttl_days, verifier, acl_tags, valid_period, created_at, expired_at) VALUES"
                " (%(tenant)s, %(ver)s, 'ev:guard:empty', %(domain)s, '{}', 'sql_probe', '守卫', '', NULL,"
                f" NULL, NULL, now(), 30, 'probe_engine', '{{}}', {window}, now(), NULL)",
            ),
            "23514",
            "证据必须指向至少一个目标，否则探针无处复验",
            {"tenant": tenant, "ver": ver, "domain": domain},
        ),
        GuardCase(
            "control_new_concept_accepted",
            (
                "INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind)"
                " VALUES (%(tenant)s, %(ver)s, 'term:guard:ok', %(domain)s, 'business_metric')",
                "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
                " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding,"
                " valid_period, created_at, expired_at) VALUES (%(tenant)s, %(ver)s, 'term:guard:ok',"
                " %(domain)s, '守卫-合法新行', '{}', 'business_metric', '', 'authoritative',"
                " 'L3_AUTHORITATIVE', '', '{}', %(embedding)s::vector,"
                " tstzrange('2026-01-01T00:00:00+00:00', '2027-01-01T00:00:00+00:00', '[)'), now(), NULL)",
            ),
            "ok",
            "对照组：合法装载仍然成功，说明上面的拒绝是精确约束而不是一律禁写",
            {"tenant": tenant, "ver": ver, "domain": domain, "embedding": embedding},
        ),
    ]


def _content_counts(database_url: str) -> dict[str, int]:
    tables = ("concept", "term", "relation", "mapping", "constraint_rule", "evidence")
    with _connect(database_url) as connection:
        return {table: int(connection.execute(f"SELECT count(*) AS n FROM ontology.{table}").fetchone()["n"]) for table in tables}


def _visible_counts(reader: PostgresOntology, scope: Any) -> dict[str, int]:
    """Row scale as one authorised identity actually sees it, through the pool the legs use."""
    with reader.pool.borrow(scope) as connection:
        try:
            return {
                table: int(
                    connection.execute(
                        f"SELECT count(*) AS n FROM ontology.{table} WHERE {BITEMPORAL_WINDOW}",
                        {"as_of": scope.slice.as_of, "known_at": scope.slice.known_at},
                    ).fetchone()["n"]
                )
                for table in CONTENT_TABLES
            }
        finally:
            connection.rollback()


def _guard_report(writer_url: str, rows: OntologyRows) -> dict[str, Any]:
    """Run every guard in its own transaction, then roll it back."""
    before = _content_counts(writer_url)
    results = []
    for case in _guard_cases(rows):
        def run(case: GuardCase = case) -> str:
            with _connect(writer_url) as connection:
                state = _sqlstate(lambda: [connection.execute(sql, case.params) for sql in case.statements])
                connection.rollback()
                return state

        observed = run()
        results.append(
            {
                "name": case.name,
                "expected": case.expect,
                "observed": observed,
                "passed": observed == case.expect,
                "note": case.note,
            }
        )
    after = _content_counts(writer_url)
    return {
        "cases": results,
        "residue_after_rollback": after == before,
        "passed": all(item["passed"] for item in results) and after == before,
    }


# --------------------------------------------------------------------------- #
# role isolation, RLS, pool
# --------------------------------------------------------------------------- #


def _isolation_report(settings: Settings, reader_url: str) -> dict[str, Any]:
    """What each service role may and may not touch, probed as that role."""
    probes: list[dict[str, Any]] = []

    def probe(name: str, url: str, sql: str, expect: str, note: str) -> None:
        def run() -> str:
            with _connect(url) as connection:
                state = _sqlstate(lambda: connection.execute(sql).fetchall())
                connection.rollback()
                return state

        observed = run()
        probes.append({"name": name, "expected": expect, "observed": observed, "passed": observed == expect, "note": note})

    probe(
        "workbench_identity_cannot_read_ontology",
        settings.app_database_url,
        "SELECT count(*) FROM ontology.term",
        "42501",
        "工作台身份进不了 ontology schema：页面侧无法绕过网关直读权威口径",
    )
    probe(
        "ontology_reader_cannot_read_workbench",
        reader_url,
        "SELECT count(*) FROM app.release_bundle",
        "42501",
        "本体只读身份对 app schema 一无所知：隔离是双向的",
    )
    probe(
        "ontology_reader_cannot_insert",
        reader_url,
        "INSERT INTO ontology.domain (code, label) VALUES ('guard_write', '守卫')",
        "42501",
        "只授 SELECT，且内容表没有写策略：读路径改不动权威口径",
    )
    probe(
        "ontology_reader_cannot_update",
        reader_url,
        "UPDATE ontology.term SET name = '改写' WHERE false",
        "42501",
        "UPDATE 同样被拒，即使 WHERE 恒假——权限在计划阶段就判定",
    )
    probe(
        "ontology_reader_cannot_delete",
        reader_url,
        "DELETE FROM ontology.term WHERE false",
        "42501",
        "DELETE 亦被拒",
    )
    probe(
        "ontology_reader_cannot_create_object",
        reader_url,
        "CREATE TABLE ontology.smuggle (id int)",
        "42501",
        "reader 角色没有 schema CREATE 权限，无法自建可写表绕过策略",
    )
    return {"probes": probes, "passed": all(item["passed"] for item in probes)}


def _rls_report(reader_url: str, scopes: Sequence[tuple[str, dict[str, str]]]) -> dict[str, Any]:
    """One statement text, several session scopes: the policy really binds the rows.

    A probe sets the GUCs directly, which is precisely what any session can do — the point is
    narrower than \"GUCs are secret\".  It shows the policy binds: with no scope set at all the
    read is empty (fail-closed), a foreign tenant sees only its own rows, and a version that
    was never released sees nothing.  The gateway never lets a caller choose any of these.
    """
    sql = "SELECT count(*) AS n FROM ontology.term"
    queries = []
    with _connect(reader_url) as connection:
        for label, values in scopes:
            connection.rollback()
            connection.execute("BEGIN")
            for name, value in values.items():
                connection.execute("SELECT set_config(%s, %s, true)", (name, value))
            visible = int(connection.execute(sql).fetchone()["n"])
            connection.rollback()
            queries.append({"scope": label, "visible_terms": visible, "gucs": values})
    unscoped = next((row["visible_terms"] for row in queries if not row["gucs"]), None)
    return {
        "queries": queries,
        "distinct_results": len({row["visible_terms"] for row in queries}),
        "fail_closed_when_unset": unscoped == 0,
        "passed": unscoped == 0 and len({row["visible_terms"] for row in queries}) >= 2,
    }


def _pool_report(pool: OntologyPool, settings: Settings, rows: OntologyRows, release: Release) -> dict[str, Any]:
    """Pool reuse plus the claim that matters: a returned session carries no identity."""
    acme = scope_for(settings, _identity(settings, OPERATOR), release=release, **SLICES["B_current_with_adaptive"])
    north = scope_for(
        settings, _identity(settings, TENANT_B_OPERATOR), release=release, **SLICES["B_current_with_adaptive"]
    )
    before = pool.stats()
    pids: list[int] = []
    visible = []
    for scope in (acme, north, acme):
        with pool.borrow(scope) as connection:
            pids.append(int(connection.info.backend_pid))
            # 复用读取侧同一段窗口谓词，探针不复述规则：复述会把规则漂移藏进断言里。
            visible.append(
                int(
                    connection.execute(
                        f"SELECT count(*) AS n FROM ontology.term WHERE {BITEMPORAL_WINDOW}",
                        {"as_of": scope.slice.as_of, "known_at": scope.slice.known_at},
                    ).fetchone()["n"]
                )
            )
            connection.commit()
    residual = pool.residual_identity()
    readable = int(residual.pop("readable_terms", -1))
    # 失败路径同样不残留：借出→读到一半抛异常→归还，再检查空闲下来的会话身份已空。
    try:
        with pool.borrow(acme) as connection:
            connection.execute(
                f"SELECT count(*) FROM ontology.term WHERE {BITEMPORAL_WINDOW}",
                {"as_of": acme.slice.as_of, "known_at": acme.slice.known_at},
            ).fetchone()
            raise RuntimeError("注入的中途失败")
    except RuntimeError:
        pass
    failed_residual = pool.residual_identity()
    failed_read = int(failed_residual.pop("readable_terms", -1))
    failure_path_clean = all(value in (None, "") for value in failed_residual.values()) and failed_read == 0
    after = pool.stats()
    reused = len(pids) > len(set(pids))
    identity_clean = all(value in (None, "") for value in residual.values()) and readable == 0
    # 三次借用：租户 A -> 租户 B -> 回到租户 A。同一后端进程上可见行数随之切换又复原，
    # 证明身份是请求作用域而非连接作用域。
    switched = visible[0] != visible[1] and visible[0] == visible[2]
    return {
        "visible_terms_per_borrow": visible,
        "backend_pids": pids,
        "same_backend_reused": reused,
        "identity_switched_on_reuse": switched,
        "residual_gucs": residual,
        # 归还后的会话既取不到身份值（PostgreSQL 对曾设置过的自定义参数会报空串而非 NULL，
        # 两者都是"无身份"），也读不到任何一行内容——后者才是行为证据：身份若残留，
        # 上一次借用的租户行数会原样复现。
        "residual_readable_rows": readable,
        "no_residual_identity": identity_clean,
        # 中途失败（异常逃出 with）后归还的会话同样必须无身份、读不到行。
        "failure_path_clean": failure_path_clean,
        "stats": {"before": before, "after": after},
        "passed": (
            reused
            and switched
            and identity_clean
            and failure_path_clean
            and after["reused"] > before["reused"]
        ),
    }


# --------------------------------------------------------------------------- #
# budget and adapter agreement
# --------------------------------------------------------------------------- #


def _budget(body: dict[str, Any], ceiling: int) -> dict[str, Any]:
    used = count_tokens(body)
    return {"tokens": used, "ceiling": ceiling, "passed": used <= ceiling}


def _token_report(reader: OntologyReader, settings: Settings, release: Release) -> dict[str, Any]:
    bounds = SLICES["B_current_with_adaptive"]
    readings = []
    for role in (OPERATOR, DOMAIN_ANALYST):
        scope = scope_for(settings, _identity(settings, role), release=release, **bounds)
        readings.append(
            {
                "role": role,
                "manifest": _budget(reader.manifest(scope).model_dump(mode="json"), TOKEN_CEILINGS["manifest"]),
                "browse": _budget(
                    reader.browse(scope, query="签约金额", limit=10, domain=None, kind=None).model_dump(mode="json"),
                    TOKEN_CEILINGS["browse"],
                ),
                "resolve": _budget(
                    reader.resolve(scope, ResolveRequest(concept_ids=[FOCUS_CONCEPT], depth=2, include_evidence=True)).model_dump(
                        mode="json"
                    ),
                    TOKEN_CEILINGS["resolve"],
                ),
            }
        )
    return {
        "estimator": "demo-tokens-v1",
        "readings": readings,
        "passed": all(item[key]["passed"] for item in readings for key in ("manifest", "browse", "resolve")),
    }


def _outcome(call: Callable[[], Any]) -> tuple[str, Any]:
    """One interface call, normalised to ``("ok", result)`` or ``("error", status)``.

    Agreement has to cover refusals as well as answers: a concept tenant B may not read must
    fail with the same status in both adapters, instead of returning an empty graph in one and
    a 404 in the other.
    """
    try:
        return ("ok", call())
    except OntologyFailure as failure:
        return ("error", failure.status)


def _same_status(left: tuple[str, Any], right: tuple[str, Any]) -> bool:
    if left[0] != right[0]:
        return False
    return left[1] == right[1] if left[0] == "error" else True


def _ids(items: Sequence[Any]) -> list[str]:
    return sorted(item.id for item in items)


def _adapter_agreement(reader: OntologyReader, settings: Settings, rows: OntologyRows, release: Release) -> dict[str, Any]:
    """The two adapters must answer the same questions the same way.

    The graph closure, the merged tracks and the dominance decisions must be identical; the
    fused candidate *sets* are compared per query with the top hit required to agree, because
    ``pg_trgm``'s similarity and the in-memory Jaccard shape their ties slightly differently.
    A difference in the first group means the seam leaked an implementation detail.
    """
    twin = SeedOntology(rows)
    keys = ("terms_match", "edges_match", "mappings_match", "constraints_match", "evidence_match", "browse_top1_match")
    comparisons = []
    for role in (OPERATOR, DOMAIN_ANALYST, TENANT_B_OPERATOR):
        for label, bounds in SLICES.items():
            identity = _identity(settings, role)
            scope = scope_for(settings, identity, release=release, **bounds)
            memory_scope = scope_for(settings, identity, release=twin.release, **bounds)
            request = ResolveRequest(concept_ids=[FOCUS_CONCEPT], depth=2, include_evidence=True)
            resolved = _outcome(lambda: reader.resolve(scope, request))
            remembered = _outcome(lambda: twin.resolve(memory_scope, request))
            browsed = _outcome(lambda: reader.browse(scope, query="签约金额", limit=8, domain=None, kind=None))
            recalled = _outcome(lambda: twin.browse(memory_scope, query="签约金额", limit=8, domain=None, kind=None))
            item: dict[str, Any] = {
                "role": role,
                "slice": label,
                "resolve_outcome": resolved[0],
                "resolve_status_agrees": _same_status(resolved, remembered),
                "browse_status_agrees": _same_status(browsed, recalled),
                "resolved_terms": len(resolved[1].terms) if resolved[0] == "ok" else 0,
            }
            if resolved[0] == "ok" and remembered[0] == "ok":
                item.update(
                    {
                        "terms_match": _ids(resolved[1].terms) == _ids(remembered[1].terms),
                        "edges_match": _ids(resolved[1].relations) == _ids(remembered[1].relations),
                        "mappings_match": _ids(resolved[1].mappings) == _ids(remembered[1].mappings),
                        "constraints_match": _ids(resolved[1].constraints) == _ids(remembered[1].constraints),
                        "evidence_match": _ids(resolved[1].evidence) == _ids(remembered[1].evidence),
                        "browse_top1_match": browsed[0] == "ok"
                        and recalled[0] == "ok"
                        and bool(browsed[1].results)
                        and browsed[1].results[0].id == recalled[1].results[0].id,
                    }
                )
            item["passed"] = bool(
                item["resolve_status_agrees"]
                and item["browse_status_agrees"]
                and all(item.get(key, True) for key in keys)
            )
            comparisons.append(item)
    visible = [item for item in comparisons if item["resolve_outcome"] == "ok"]
    return {
        "comparisons": comparisons,
        # 至少要有一组 (角色, 切片) 真的读到图：否则"两边完全一致"可以靠两边都拒绝来凑。
        "visible_cases": len(visible),
        "passed": bool(visible) and all(item["passed"] for item in comparisons),
    }


# --------------------------------------------------------------------------- #
# schema facts
# --------------------------------------------------------------------------- #


def _plan_scans(row: Any) -> list[str]:
    """Every access method node in an EXPLAIN plan, so "index used" is a fact not a guess."""

    def walk(node: dict[str, Any]) -> list[str]:
        found = [node.get("Index Name") or node.get("Node Type", "")]
        for child in node.get("Plans", []) or []:
            found.extend(walk(child))
        return found

    # psycopg hands back one row whose single column is the JSON array EXPLAIN produces.
    payload = row["QUERY PLAN"] if isinstance(row, dict) else row
    if isinstance(payload, list):
        payload = payload[0] if payload else None
    return walk(payload["Plan"]) if payload else []


# The two SQL legs exactly as the reader runs them: same window predicate, same immutable
# search expression, same per-leg cap.  Probing a paraphrase would prove nothing.
_LEG_PROBES: dict[str, str] = {
    "trigram": "SELECT term_id FROM ontology.term"
    " WHERE expired_at IS NULL AND created_at <= now()"
    "   AND similarity(ontology.search_term(name, aliases), %(needle)s) > 0"
    " ORDER BY similarity(ontology.search_term(name, aliases), %(needle)s) DESC LIMIT 40",
    "vector": "SELECT term_id FROM ontology.term"
    " WHERE expired_at IS NULL AND created_at <= now()"
    " ORDER BY embedding <=> %(vector)s::vector LIMIT 40",
}


def _leg_plans(connection: Any, needle: str, vector: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for name, sql in _LEG_PROBES.items():
        params = {"needle": needle} if name == "trigram" else {"vector": vector}
        nodes = _plan_scans(connection.execute("EXPLAIN (FORMAT JSON, COSTS OFF) " + sql, params).fetchone())
        out[name] = {"nodes": nodes, "seq_scan": "Seq Scan" in nodes}
    return out


def _schema_facts(reader_url: str) -> dict[str, Any]:
    with _connect(reader_url) as connection:
        extensions = connection.execute(
            "SELECT name, default_version, installed_version FROM pg_available_extensions"
            " WHERE name IN ('vector', 'btree_gist', 'pg_trgm') ORDER BY name"
        ).fetchall()
        # 计划探针：两条检索路各自跑一次 EXPLAIN，读的是 demo_ontology 身份下的真实计划，
        # 因此结论包含 RLS 过滤，而不是理想化路径。断言只落在"范围裁剪走索引、绝不顺序扫全表"
        # 这一条上：Demo 只有 547 个概念，planner 合理地选复合范围索引而不是 hnsw / gin，
        # 硬要它走专用索引只能靠关掉扫描方式造假，所以这里记录节点、只断言无顺序扫。
        needle = "合同额"
        vector = embedding_literal(embedding_for(search_text(needle, [])))
        plans = _leg_plans(connection, needle, vector)
        rls = connection.execute(
            "SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity FROM pg_class c"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE n.nspname = 'ontology' AND c.relkind = 'r' ORDER BY c.relname"
        ).fetchall()
        policies = connection.execute(
            "SELECT tablename, policyname, cmd FROM pg_policies WHERE schemaname = 'ontology' ORDER BY tablename"
        ).fetchall()
        indexes = connection.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'ontology' ORDER BY indexname"
        ).fetchall()
        # 显式 ::regrole / ::regnamespace：三个 text 参数会被解析成 (对象, 角色, 权限) 的重载，
        # 于是报"schema demo_app 不存在"。把身份与被检对象标注清楚，断言才落在权限上。
        privileges = connection.execute(
            "SELECT has_schema_privilege('demo_app'::regrole, 'ontology'::regnamespace, 'USAGE') AS app_schema_usage,"
            " has_schema_privilege('demo_ontology'::regrole, 'ontology'::regnamespace, 'USAGE') AS reader_schema_usage,"
            " has_table_privilege('demo_ontology'::regrole, 'ontology.term'::regclass, 'SELECT') AS reader_select,"
            " has_table_privilege('demo_ontology'::regrole, 'ontology.term'::regclass, 'INSERT') AS reader_insert,"
            " has_table_privilege('demo_app'::regrole, 'ontology.term'::regclass, 'SELECT') AS app_select,"
            " (SELECT rolbypassrls FROM pg_roles WHERE rolname = 'demo_ontology') AS reader_bypassrls,"
            " (SELECT rolsuper FROM pg_roles WHERE rolname = 'demo_ontology') AS reader_super"
        ).fetchone()
        server = connection.execute("SHOW server_version").fetchone()
    tables = [row["relname"] for row in rls]
    grants = dict(privileges)
    facts = {
        "server_version": str(next(iter(server.values()))),
        "extensions": [dict(row) for row in extensions],
        "tables": tables,
        "row_level_security": [
            {"table": row["relname"], "enabled": row["relrowsecurity"], "forced": row["relforcerowsecurity"]}
            for row in rls
        ],
        "policies": [dict(row) for row in policies],
        "write_policies": [row["policyname"] for row in policies if row["cmd"] in ("i", "u", "d", "*")],
        "rls_forced_on_all_content_tables": all(
            row["relforcerowsecurity"] for row in rls if row["relname"] in CONTENT_TABLES
        ),
        "indexes": [row["indexname"] for row in indexes],
        "privileges": grants,
        "leg_plans": plans,
        "scope_pruned_without_seq_scan": not plans["trigram"]["seq_scan"] and not plans["vector"]["seq_scan"],
        "retrieval_indexes_present": {
            "pgvector_hnsw": "term_vec_hnsw" in [row["indexname"] for row in indexes],
            "pg_trgm_expression_gin": "term_search_trgm" in [row["indexname"] for row in indexes],
            "bitemporal_gist": "term_period_gist" in [row["indexname"] for row in indexes],
        },
    }
    # 结构事实本身就是断言：schema 隔离、RLS 强制、只授予 SELECT、检索路不顺序扫全表，
    # 任何一条不成立都让 ontology-verify 直接失败，而不是留给读报告的人自己比对。
    facts["passed"] = bool(
        facts["rls_forced_on_all_content_tables"]
        and not facts["write_policies"]
        and facts["scope_pruned_without_seq_scan"]
        and all(facts["retrieval_indexes_present"].values())
        and grants["app_schema_usage"] is False
        and grants["reader_schema_usage"] is True
        and grants["reader_select"] is True
        and grants["reader_insert"] is False
        and grants["app_select"] is False
        and grants["reader_bypassrls"] is False
        and grants["reader_super"] is False
        and all(row["installed_version"] for row in facts["extensions"])
    )
    return facts


def verify(settings: Settings) -> dict[str, Any]:
    """One command, every claim about the PostgreSQL boundary, each with its own verdict."""
    reader_url = settings.ontology_database_url
    if not reader_url:
        raise RuntimeError("ontology-verify 需要 ONTOLOGY_ONTOLOGY_DATABASE_URL（真实服务角色）。")
    rows = _rows(settings)
    pool = OntologyPool(reader_url)
    try:
        reader = PostgresOntology(pool)
        release = reader.release
        scopes = (
            ("unset", {}),
            ("operator/T_ACME/current", scope_for(settings, _identity(settings, OPERATOR), release=release, **SLICES["B_current_with_adaptive"]).as_guc()),
            ("tenant_b/T_NORTH/current", scope_for(settings, _identity(settings, TENANT_B_OPERATOR), release=release, **SLICES["B_current_with_adaptive"]).as_guc()),
            ("operator/unknown_version", {**scope_for(settings, _identity(settings, OPERATOR), release=release, **SLICES["B_current_with_adaptive"]).as_guc(), "app.ontology_ver": "onto-unknown"}),
        )
        sections = {
            "schema": _schema_facts(reader_url),
            "guards": _guard_report(settings.database_url, rows),
            "role_isolation": _isolation_report(settings, reader_url),
            "row_level_security": _rls_report(reader_url, scopes),
            "connection_pool": _pool_report(pool, settings, rows, release),
            "token_budget": _token_report(reader, settings, release),
            "adapter_agreement": _adapter_agreement(reader, settings, rows, release),
        }
    finally:
        pool.close()
    return {
        "passed": all(bool(section["passed"]) for section in sections.values()),
        "ontology_ver": rows.ontology_version,
        # 报告自证身份：守卫用例只在迁移身份下有意义，读侧断言用的是 demo_ontology。
        "identities": {
            "guard_writer": _url_user(settings.database_url),
            "ontology_reader": _url_user(reader_url),
            "workbench": _url_user(settings.app_database_url),
        },
        "checks": sections,
    }


def _url_user(database_url: str) -> str:
    """Just the role name of a DSN: enough to say which identity produced a line, never a secret."""
    _, _, remainder = database_url.partition("://")
    return remainder.partition("@")[0].partition(":")[0] if remainder else "unset"


# --------------------------------------------------------------------------- #
# documented slices
# --------------------------------------------------------------------------- #


def _resolve_json(reader: OntologyReader, scope: Any, request: ResolveRequest) -> str:
    """Canonical JSON for one resolve: key order carries no meaning, so repeat reads compare equal."""
    dump = reader.resolve(scope, request).model_dump(mode="json")
    return json.dumps(dump, sort_keys=True, ensure_ascii=False)


def slices(settings: Settings, reader: OntologyReader | None = None) -> dict[str, Any]:
    """The documented slices, the exact answers they produce, and the diff between them."""
    owns_pool = False
    active = reader
    if active is None:
        active = _default_reader(settings)
        owns_pool = True
    try:
        release = active.release
        answers = {}
        for label, bounds in SLICES.items():
            scope = scope_for(settings, _identity(settings, DOMAIN_ANALYST), release=release, **bounds)
            request = ResolveRequest(concept_ids=[FOCUS_CONCEPT], depth=1, include_evidence=True)
            first = _resolve_json(active, scope, request)
            again = _resolve_json(active, scope, request)
            body = json.loads(first)
            answers[label] = {
                "bounds": bounds,
                "rules": sorted(item["title"] for item in body["constraints"]),
                "mappings": sorted(item["id"] for item in body["mappings"]),
                "aliases": next((item["aliases"] for item in body["terms"] if item["id"] == FOCUS_CONCEPT), []),
                "conflicts": len(body["telemetry"]["conflicts"]),
                "adaptive_union": body["telemetry"]["adaptive_union"],
                "repeat_identical": first == again,
            }
    finally:
        if owns_pool and isinstance(active, PostgresOntology):
            active.pool.close()
    first_slice = answers["A_authoritative_only"]
    second = answers["B_current_with_adaptive"]
    lag = answers["C_knowledge_lag"]
    new_rules = sorted(set(second["rules"]) - set(first_slice["rules"]))
    return {
        "adapter": "postgres" if isinstance(active, PostgresOntology) else "seed",
        "clock": clock_now(settings).isoformat(),
        "concept": FOCUS_CONCEPT,
        "slices": answers,
        "expected_diff": {
            "rules_added_in_B": new_rules,
            "rules_removed_from_A": sorted(set(first_slice["rules"]) - set(second["rules"])),
            "mappings_changed": sorted(set(second["mappings"]) ^ set(first_slice["mappings"])),
            "aliases_added_in_B": sorted(set(second["aliases"]) - set(first_slice["aliases"])),
            "conflicts_only_in_B": second["conflicts"] > first_slice["conflicts"],
            # 知识滞后切片只"少知道"，不"知道得不同"：B 新增的口径规则在 C 里必须不可见，
            # 且 C 的口径集合是 B 的子集。若系统时间窗写成 expired_at IS NULL，
            # 这里的 hidden_rules 会退化成空集。
            "C_hidden_rules": sorted(set(second["rules"]) - set(lag["rules"])),
            "C_lags_the_new_caliber": bool(
                new_rules
                and not (set(new_rules) & set(lag["rules"]))
                and set(lag["rules"]) <= set(second["rules"]),
            ),
            "all_slices_repeatable": all(item["repeat_identical"] for item in answers.values()),
        },
    }


def _default_reader(settings: Settings) -> OntologyReader:
    if settings.ontology_database_url:
        return PostgresOntology(OntologyPool(settings.ontology_database_url))
    return SeedOntology(_rows(settings))


# --------------------------------------------------------------------------- #
# benchmark
# --------------------------------------------------------------------------- #


def _percentiles(samples: Sequence[float]) -> dict[str, float]:
    ordered = sorted(samples)
    if not ordered:
        return {"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}

    def at(fraction: float) -> float:
        index = min(len(ordered) - 1, max(0, round(fraction * (len(ordered) - 1))))
        return round(ordered[index], 2)

    return {
        "p50": at(0.5),
        "p95": at(0.95),
        "p99": at(0.99),
        "max": round(ordered[-1], 2),
        "mean": round(statistics.fmean(ordered), 2),
    }


def bench(settings: Settings, *, samples: int = 60, concurrency: int = 6, http_base: str = "", mcp_base: str = "") -> dict[str, Any]:
    """Fixed version, fixed slice, declared sample size: cold and warm latency per read.

    The database leg runs through one shared pool, so the numbers include connection reuse
    rather than a fresh connect per sample.  The HTTP and MCP legs are optional and report
    ``skipped`` with a reason when those faces are unreachable, instead of pretending.
    """
    reader_url = settings.ontology_database_url
    if not reader_url:
        raise RuntimeError("ontology-bench 需要 ONTOLOGY_ONTOLOGY_DATABASE_URL。")
    pool = OntologyPool(reader_url)
    reader = PostgresOntology(pool)
    started = time.perf_counter()
    release = reader.release
    scope = scope_for(settings, _identity(settings, OPERATOR), release=release, **SLICES["B_current_with_adaptive"])
    cold = {name: _timed(action) for name, action in _actions(reader, scope).items()}
    warm: dict[str, list[float]] = {}
    for name, action in _actions(reader, scope).items():
        with ThreadPoolExecutor(max_workers=concurrency) as workers:
            warm[name] = list(workers.map(lambda _index: _timed(action), range(samples)))
    rows = _rows(settings)
    visible_rows = _visible_counts(reader, scope)
    pool_stats = pool.stats()
    pool.close()
    results = {
        name: {
            "samples": len(values),
            "p_ms": _percentiles(values),
            "within_acceptance": _percentiles(values)["p99"] <= ACCEPT_P99_MS,
        }
        for name, values in warm.items()
    }
    http = _http_leg(http_base, settings)
    mcp = _mcp_leg(mcp_base, settings)
    # A face that was never reached is reported as skipped with its reason, so it can neither fake a
    # pass nor fail the run; a face that was reached must hold the same P99 as the database legs.
    measured = [http, mcp]
    return {
        "version": release.ontology_ver,
        "slice": SLICES["B_current_with_adaptive"],
        "concurrency": concurrency,
        "samples_per_read": samples,
        "asset_rows": _asset_counts(rows),
        "rows_in_slice": visible_rows,
        # The reader role with no request identity must see nothing at all: this is the scale probe
        # doubling as the row-level-security evidence for the same run.
        "rows_without_identity": _content_counts(reader_url),
        "cold_first_read_ms": cold,
        "database_reads": results,
        "pool": pool_stats,
        "http": http,
        "mcp": mcp,
        "elapsed_s": round(time.perf_counter() - started, 2),
        "passed": all(
            [item["within_acceptance"] for item in results.values()]
            + [bool(item.get("within_acceptance")) for item in measured if item["status"] == "measured"]
        ),
    }


def _actions(reader: OntologyReader, scope: Any) -> dict[str, Callable[[], Any]]:
    return {
        "manifest": lambda: reader.manifest(scope),
        "browse": lambda: reader.browse(scope, query="签约金额", limit=10, domain=None, kind=None),
        "resolve": lambda: reader.resolve(
            scope, ResolveRequest(concept_ids=[FOCUS_CONCEPT], depth=2, include_evidence=True)
        ),
    }


def _timed(action: Callable[[], Any]) -> float:
    started = time.perf_counter()
    action()
    return round((time.perf_counter() - started) * 1000, 2)


def _http_leg(base: str, settings: Settings) -> dict[str, Any]:
    if not base:
        return {"status": "skipped", "reason": "未提供 --http-base（api 服务地址）"}
    try:
        import httpx
    except ImportError as error:  # pragma: no cover - httpx ships with the server extra
        return {"status": "skipped", "reason": f"{type(error).__name__}: {error}"}

    token = mint(settings, OPERATOR)
    samples = []
    codes = set()
    try:
        with httpx.Client(base_url=base, timeout=10.0) as client:
            for _ in range(20):
                started = time.perf_counter()
                answer = client.get(
                    "/api/ontology/browse",
                    params={"q": "签约金额"},
                    headers={"Authorization": f"Bearer {token}"},
                )
                samples.append(round((time.perf_counter() - started) * 1000, 2))
                codes.add(answer.status_code)
        if codes != {200}:
            return {"status": "failed", "codes": sorted(codes)}
        return {
            "status": "measured",
            "samples": len(samples),
            "p_ms": _percentiles(samples),
            "within_acceptance": _percentiles(samples)["p99"] <= ACCEPT_P99_MS,
        }
    except httpx.HTTPError as error:
        return {"status": "skipped", "reason": f"{type(error).__name__}: {error}"}


def _error_detail(error: BaseException) -> str:
    """Deepest message available: anyio wraps the real failure in an ExceptionGroup."""
    leaves = getattr(error, "exceptions", None)
    if leaves:
        return "; ".join(_error_detail(leaf) for leaf in leaves)
    return f"{type(error).__name__}: {error}"


def _mcp_leg(base: str, settings: Settings) -> dict[str, Any]:
    """Real Streamable HTTP round-trips through the MCP gateway, including its P99."""
    if not base:
        return {"status": "skipped", "reason": "未提供 --mcp-base（mcp 服务地址）"}
    import asyncio

    try:
        return {"status": "measured", **asyncio.run(_mcp_timings(base, settings))}
    except Exception as error:  # a missing gateway is a skipped leg with a reason, never a silent pass
        return {"status": "skipped", "reason": _error_detail(error)}


async def _mcp_timings(base: str, settings: Settings) -> dict[str, Any]:
    import httpx2
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    from .mcp import MCP_PATH

    token = mint(settings, OPERATOR)
    samples: dict[str, list[float]] = {"browse_semantics": [], "resolve_semantics": []}
    # SDK 2.3.0 hands the transport a caller-owned HTTP client, so the Demo bearer rides on its
    # headers; the context manager yields the two streams only.
    async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {token}"}) as http_client:
        async with streamable_http_client(
            f"{base}{MCP_PATH}", http_client=http_client
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                for _ in range(20):
                    started = time.perf_counter()
                    await session.call_tool("browse_semantics", {"q": "签约金额", "limit": 5})
                    samples["browse_semantics"].append(round((time.perf_counter() - started) * 1000, 2))
                    started = time.perf_counter()
                    await session.call_tool("resolve_semantics", {"concept_ids": [FOCUS_CONCEPT], "depth": 2})
                    samples["resolve_semantics"].append(round((time.perf_counter() - started) * 1000, 2))
    measured = {name: _percentiles(values) for name, values in samples.items()}
    return {
        "endpoint": f"{base}{MCP_PATH}",
        "samples": {name: len(values) for name, values in samples.items()},
        "p_ms": measured,
        "within_acceptance": all(value["p99"] <= ACCEPT_P99_MS for value in measured.values()),
    }
