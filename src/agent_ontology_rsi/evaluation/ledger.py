"""迭代 2 · 评测账本：按容器身份划分的持久化接缝。

三个适配器，对应三种数据库身份，权限边界由迁移写在角色层而不是应用代码里：

* :class:`AppEvaluationLedger` 连 ``demo_app``——只看得到 ``app`` 里的授权聚合面，
  能排队、能读自己发起的运行与有权读取的运行报告；
* :class:`EvaluationWorkerLedger` 连 ``demo_evaluator``——唯一能读 ``snapshot``／
  ``evaluation`` 两个 schema 的身份，也是唯一能推进运行状态、写逐题结果与回放轨迹的身份；
* :class:`InMemoryLedger` 同时满足两面，供 ``verify-eval`` 自检在没有数据库时跑通全流程。

运行状态机：``queued → running → succeeded|failed``。状态只由 Worker 推进；``demo_app``
没有 UPDATE 权限，因此页面无法伪造"已通过"。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Sequence

from ..contracts import (
    EvaluationMetric,
    EvaluationRun,
    EvaluationSummary,
    FailureCluster,
)
from ..runtime import EVAL_DATASET_VERSION, Settings, clock_now
from ..store import StoreUnavailable
from .assets import ROLLING_WINDOWS, GeneratedAsset, fingerprint_rows, window_bounds

EVAL_RUN_EVENT = "run"
RELEASE_BUNDLE_ID = "R_demo"


class EvalAnchorUnavailable(RuntimeError):
    """题库版本没有登记锚点：宁可拒绝提交，也不悄悄回退到"最新数据"。"""


class RollingBatchUnavailable(RuntimeError):
    """注入的时钟之前没有任何已闭合的滚动批次：这批没有可评测的对象。"""


def closed_rolling_window(moment: datetime) -> str | None:
    """The newest rolling batch whose sampling week ended at or before ``moment``."""
    closed = [
        window_key
        for window_key in ROLLING_WINDOWS
        if window_bounds(window_key)[1] <= moment.astimezone(timezone.utc)
    ]
    return closed[-1] if closed else None


def frozen_window_keys(freeze_rows: Sequence[dict[str, Any]], moment: datetime) -> set[str]:
    """Window keys whose freeze interval contains ``moment`` (ISO strings accepted)."""
    now = moment.astimezone(timezone.utc)

    def instant(value: Any) -> datetime:
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return value.astimezone(timezone.utc)

    return {row["window_key"] for row in freeze_rows if instant(row["starts_at"]) <= now < instant(row["ends_at"])}


def _connect(database_url: str) -> Any:
    import psycopg

    if not database_url:
        raise StoreUnavailable("database URL is not configured")
    try:
        return psycopg.connect(database_url, connect_timeout=5)
    except psycopg.Error as error:
        raise StoreUnavailable("PostgreSQL is unavailable") from error


def _json(value: Any) -> Any:
    from psycopg.types.json import Jsonb

    return Jsonb(value)


# ---------------------------------------------------------------------------
# 冻结快照的物化与核验
# ---------------------------------------------------------------------------
def materialize(settings: Settings, asset: GeneratedAsset, *, database_url: str | None = None) -> dict[str, Any]:
    """Write the frozen snapshot, the question bank and the authorized aggregates.

    Only the one-shot bootstrap identity may run this: ``demo_evaluator`` holds SELECT
    on ``snapshot`` and cannot rewrite the facts the oracle is rebuilt from.
    """
    url = database_url or settings.database_url
    counts: dict[str, int] = {}
    with _connect(url) as connection:
        # 结果表不清空：验收跑过的运行是证据；资产表才需要按冻结快照重建。
        connection.execute("DELETE FROM evaluation.question")
        connection.execute(
            "TRUNCATE snapshot.metric_fact, snapshot.identity_scope, snapshot.scope_block,"
            " snapshot.traffic_sample, snapshot.term, snapshot.mapping, snapshot.constraint_rule, snapshot.meta"
        )
        _insert_semantics(connection, asset)
        counts["facts"] = _execute_all(
            connection,
            """
            INSERT INTO snapshot.metric_fact (domain, measure, scope_key, period, caliber, amount, unit)
            VALUES (%(domain)s, %(measure)s, %(scope_key)s, %(period)s, %(caliber)s, %(amount)s, %(unit)s)
            """,
            asset.facts,
        )
        counts["grants"] = _execute_all(
            connection,
            """
            INSERT INTO snapshot.identity_scope (subject, domain, scope_key, tenant, can_write)
            VALUES (%(subject)s, %(domain)s, %(scope_key)s, %(tenant)s, %(can_write)s)
            ON CONFLICT DO NOTHING
            """,
            asset.identities,
        )
        counts["scope_blocks"] = _execute_all(
            connection,
            """
            INSERT INTO snapshot.scope_block (subject, domain, scope_key, reason)
            VALUES (%(subject)s, %(domain)s, %(scope_key)s, %(reason)s)
            ON CONFLICT DO NOTHING
            """,
            asset.scope_blocks,
        )
        counts["traffic"] = _execute_all(
            connection,
            """
            INSERT INTO snapshot.traffic_sample (sample_id, window_key, asked_at, domain, scope_key, phrasing, tenant)
            VALUES (%(sample_id)s, %(window_key)s, %(asked_at)s, %(domain)s, %(scope_key)s, %(phrasing)s, %(tenant)s)
            ON CONFLICT (sample_id) DO NOTHING
            """,
            asset.traffic,
        )
        connection.execute(
            """
            INSERT INTO snapshot.meta (snapshot_id, built_at, generator_version, seed, fingerprint)
            VALUES (%(snapshot_id)s, now(), %(generator_version)s, %(seed)s, %(fingerprint)s)
            ON CONFLICT (snapshot_id) DO UPDATE SET
                built_at = now(),
                generator_version = EXCLUDED.generator_version,
                seed = EXCLUDED.seed,
                fingerprint = EXCLUDED.fingerprint
            """,
            {
                "snapshot_id": asset.snapshot_id,
                "generator_version": asset.generator_version,
                "seed": asset.seed,
                "fingerprint": asset.snapshot_fingerprint,
            },
        )
        counts["questions"] = _execute_all(connection, _QUESTION_INSERT, question_rows(asset))
        counts["options"] = _execute_all(
            connection,
            """
            INSERT INTO app.evaluation_option (
                id, label, mode, set_key, dataset_version, seeds, question_count,
                allowed_roles, reader_roles, expires_at
            )
            VALUES (
                %(id)s, %(label)s, %(mode)s, %(set_key)s, %(dataset_version)s,
                %(seeds)s, %(question_count)s, %(allowed_roles)s, %(reader_roles)s, %(expires_at)s
            )
            ON CONFLICT (id) DO UPDATE SET
                label = EXCLUDED.label,
                mode = EXCLUDED.mode,
                set_key = EXCLUDED.set_key,
                dataset_version = EXCLUDED.dataset_version,
                seeds = EXCLUDED.seeds,
                question_count = EXCLUDED.question_count,
                allowed_roles = EXCLUDED.allowed_roles,
                reader_roles = EXCLUDED.reader_roles,
                expires_at = EXCLUDED.expires_at
            """,
            asset.options,
        )
        counts["freeze_windows"] = _execute_all(
            connection,
            """
            INSERT INTO app.eval_freeze_window (set_key, window_key, starts_at, ends_at, reason)
            VALUES (%(set_key)s, %(window_key)s, %(starts_at)s, %(ends_at)s, %(reason)s)
            ON CONFLICT (set_key, window_key) DO UPDATE SET
                starts_at = EXCLUDED.starts_at,
                ends_at = EXCLUDED.ends_at,
                reason = EXCLUDED.reason
            """,
            asset.freeze_windows,
        )
        connection.execute(
            """
            INSERT INTO app.eval_dataset_version (
                dataset_version, snapshot_id, evaluation_version, model_version, dataset_hash,
                question_counts, generator_version, seed
            )
            VALUES (
                %(dataset_version)s, %(snapshot_id)s, %(evaluation_version)s, %(model_version)s,
                %(dataset_hash)s, %(question_counts)s, %(generator_version)s, %(seed)s
            )
            ON CONFLICT (dataset_version) DO UPDATE SET
                snapshot_id = EXCLUDED.snapshot_id,
                evaluation_version = EXCLUDED.evaluation_version,
                model_version = EXCLUDED.model_version,
                dataset_hash = EXCLUDED.dataset_hash,
                question_counts = EXCLUDED.question_counts,
                generator_version = EXCLUDED.generator_version,
                seed = EXCLUDED.seed
            """,
            {
                "dataset_version": asset.dataset_version,
                "snapshot_id": asset.snapshot_id,
                "evaluation_version": asset.evaluation_version,
                "model_version": asset.model_version,
                "dataset_hash": asset.dataset_hash,
                "question_counts": _json(asset.counts()),
                "generator_version": asset.generator_version,
                "seed": asset.seed,
            },
        )
    return {"snapshot_id": asset.snapshot_id, **counts}


def _insert_semantics(connection: Any, asset: GeneratedAsset) -> None:
    _execute_all(
        connection,
        """
        INSERT INTO snapshot.term (concept_id, domain, name, aliases, kind, measure)
        VALUES (%(concept_id)s, %(domain)s, %(name)s, %(aliases)s, %(kind)s, %(measure)s)
        ON CONFLICT (concept_id) DO UPDATE SET
            domain = EXCLUDED.domain,
            name = EXCLUDED.name,
            aliases = EXCLUDED.aliases,
            kind = EXCLUDED.kind,
            measure = EXCLUDED.measure
        """,
        asset.terms,
    )
    _execute_all(
        connection,
        """
        INSERT INTO snapshot.mapping (mapping_id, concept_id, expression, authority, measure)
        VALUES (%(mapping_id)s, %(concept_id)s, %(expression)s, %(authority)s, %(measure)s)
        ON CONFLICT (mapping_id) DO UPDATE SET
            concept_id = EXCLUDED.concept_id,
            expression = EXCLUDED.expression,
            authority = EXCLUDED.authority,
            measure = EXCLUDED.measure
        """,
        asset.mappings,
    )
    _execute_all(
        connection,
        """
        INSERT INTO snapshot.constraint_rule (
            constraint_id, concept_id, domain, measure, mandatory_caliber, rule, severity
        )
        VALUES (
            %(constraint_id)s, %(concept_id)s, %(domain)s, %(measure)s,
            %(mandatory_caliber)s, %(rule)s, %(severity)s
        )
        ON CONFLICT (constraint_id) DO UPDATE SET
            concept_id = EXCLUDED.concept_id,
            domain = EXCLUDED.domain,
            measure = EXCLUDED.measure,
            mandatory_caliber = EXCLUDED.mandatory_caliber,
            rule = EXCLUDED.rule,
            severity = EXCLUDED.severity
        """,
        asset.constraints,
    )


_QUESTION_INSERT = """
INSERT INTO evaluation.question (
    question_id, dataset_version, set_key, window_key, domain, template_id, prompt, script,
    expected_terms, expected_mappings, mandatory_constraints, expected_domains,
    oracle, oracle_fingerprint, permission_profile, deviations, hidden_value, seed
)
VALUES (
    %(question_id)s, %(dataset_version)s, %(set_key)s, %(window_key)s, %(domain)s,
    %(template_id)s, %(prompt)s, %(script)s, %(expected_terms)s, %(expected_mappings)s,
    %(mandatory_constraints)s, %(expected_domains)s, %(oracle)s, %(oracle_fingerprint)s,
    %(permission_profile)s, %(deviations)s, %(hidden_value)s, %(seed)s
)
ON CONFLICT (question_id) DO UPDATE SET
    dataset_version = EXCLUDED.dataset_version,
    set_key = EXCLUDED.set_key,
    window_key = EXCLUDED.window_key,
    domain = EXCLUDED.domain,
    template_id = EXCLUDED.template_id,
    prompt = EXCLUDED.prompt,
    script = EXCLUDED.script,
    expected_terms = EXCLUDED.expected_terms,
    expected_mappings = EXCLUDED.expected_mappings,
    mandatory_constraints = EXCLUDED.mandatory_constraints,
    expected_domains = EXCLUDED.expected_domains,
    oracle = EXCLUDED.oracle,
    oracle_fingerprint = EXCLUDED.oracle_fingerprint,
    permission_profile = EXCLUDED.permission_profile,
    deviations = EXCLUDED.deviations,
    hidden_value = EXCLUDED.hidden_value,
    seed = EXCLUDED.seed
"""


def stored_oracle(oracle: dict[str, Any]) -> dict[str, Any]:
    """The oracle as persisted: the rebuild recipe with its preview string removed."""
    return {key: value for key, value in oracle.items() if key != "truth_preview"}


def question_rows(asset: GeneratedAsset) -> list[dict[str, Any]]:
    """The bank as stored: annotations plus the rebuild recipe, never the pre-computed answer.

    ``oracle`` drops ``truth_preview`` so the only route to a score is to re-execute the SQL or the
    registered mock API against the frozen snapshot. ``deviations`` and ``hidden_value`` are the
    grader's recipe and stay inside the evaluator-only ``evaluation`` schema.
    """
    return [
        {
            "question_id": row["question_id"],
            "dataset_version": asset.dataset_version,
            "set_key": row["set_key"],
            "window_key": row.get("window_key"),
            "domain": row["domain"],
            "template_id": row["template_id"],
            "prompt": row["prompt"],
            "script": _json(row["script"]),
            "expected_terms": row["expected_terms"],
            "expected_mappings": row["expected_mappings"],
            "mandatory_constraints": row["mandatory_constraints"],
            "expected_domains": row["expected_domains"],
            "oracle": _json(stored_oracle(row["oracle"])),
            "oracle_fingerprint": row["oracle"]["fingerprint"],
            "permission_profile": _json(row["permission_profile"]),
            "deviations": _json(row.get("deviations") or []),
            "hidden_value": row.get("hidden_value"),
            "seed": row["seed"],
        }
        for row in asset.questions
    ]


def _execute_all(connection: Any, sql: str, rows: Sequence[dict[str, Any]]) -> int:
    for row in rows:
        connection.execute(sql, row)
    return len(rows)


def snapshot_state(settings: Settings) -> dict[str, Any]:
    """Re-read the frozen snapshot as the evaluator role and recompute its fingerprint."""
    with _dict_connect(settings.database_url) as connection:
        tables = {
            table: connection.execute(f"SELECT count(*) AS total FROM snapshot.{table}").fetchone()["total"]
            for table in (
                "term",
                "mapping",
                "constraint_rule",
                "metric_fact",
                "identity_scope",
                "scope_block",
                "traffic_sample",
            )
        }
        rows = [
            dict(row)
            for row in connection.execute(
                "SELECT domain, measure, scope_key, period, caliber, amount, unit FROM snapshot.metric_fact"
            ).fetchall()
        ]
        identities = _fetch(connection, "snapshot.identity_scope", "subject, domain, scope_key")
        blocks = _fetch(connection, "snapshot.scope_block", "subject, domain, scope_key")
        terms = _fetch(connection, "snapshot.term", "concept_id")
        mappings = _fetch(connection, "snapshot.mapping", "mapping_id")
        constraints = _fetch(connection, "snapshot.constraint_rule", "constraint_id")
        traffic = _fetch(connection, "snapshot.traffic_sample", "sample_id")
        meta = connection.execute(
            "SELECT snapshot_id, generator_version, seed, fingerprint FROM snapshot.meta ORDER BY built_at DESC LIMIT 1"
        ).fetchone()
        questions = connection.execute(
            "SELECT set_key, count(*) FROM evaluation.question GROUP BY set_key ORDER BY set_key"
        ).fetchall()
        writable = _write_attempt(connection)
    recomputed = fingerprint_rows(
        rows,
        terms,
        mappings,
        constraints,
        identities,
        blocks,
        traffic,
    )
    registered = meta["fingerprint"] if meta else ""
    return {
        "snapshot_id": meta["snapshot_id"] if meta else "",
        "generator_version": meta["generator_version"] if meta else "",
        "seed": meta["seed"] if meta else None,
        "stored_fingerprint": registered,
        "recomputed_fingerprint": recomputed,
        "fingerprint_matches": bool(registered) and registered == recomputed,
        "read_only": writable,
        "tables": tables,
        "question_counts": {row["set_key"]: row["count"] for row in questions},
    }


def _fetch(connection: Any, table: str, columns: str) -> list[dict[str, Any]]:
    return [dict(row) for row in connection.execute(f"SELECT {columns} FROM {table}").fetchall()]


def _write_attempt(connection: Any) -> dict[str, Any]:
    """Prove the snapshot is read-only for this role by actually trying to write it."""
    try:
        connection.execute("INSERT INTO snapshot.metric_fact (domain) VALUES ('probe')")
    except Exception as error:  # permission denied is the expected, reported outcome
        return {"denied": True, "error": _short(error)}
    connection.rollback()
    return {"denied": False, "error": "snapshot accepted a write"}


def fixed_overlap(settings: Settings) -> dict[str, Any]:
    """The duplication-construction entry point: how stored sets overlap, group by group.

    Read through the evaluator identity so an acceptance run can rebuild the same
    judgement the generator asserted in memory, straight from ``evaluation.question``.
    The grouping matches :meth:`GeneratedAsset.fixed_overlaps`: the constructed sets are
    compared pairwise, and the rolling batch only has to be distinct inside its own window.
    """
    pairs = _rows(
        settings.database_url,
        """
        SELECT a.set_key AS left, b.set_key AS right, count(DISTINCT a.prompt) AS shared
        FROM evaluation.question a
        JOIN evaluation.question b ON b.prompt = a.prompt AND b.set_key > a.set_key
        WHERE a.set_key IN ('smoke', 'core', 'dev', 'blind', 'security')
          AND b.set_key IN ('smoke', 'core', 'dev', 'blind', 'security')
        GROUP BY a.set_key, b.set_key
        """,
    )
    inside = _rows(
        settings.database_url,
        """
        SELECT set_key AS grp, count(*) AS rows, count(DISTINCT prompt) AS distinct_prompts
        FROM evaluation.question WHERE set_key <> 'rolling' GROUP BY set_key
        UNION ALL
        SELECT 'rolling@' || window_key, count(*), count(DISTINCT prompt)
        FROM evaluation.question WHERE set_key = 'rolling' GROUP BY window_key
        ORDER BY 1
        """,
    )
    overlap = {f"{row['left']}/{row['right']}": int(row["shared"]) for row in pairs}
    for row in inside:
        overlap[f"{row['grp']}/self"] = int(row["rows"]) - int(row["distinct_prompts"])
    return {"overlap": overlap, "per_set": inside}


def anchor_report(settings: Settings) -> dict[str, Any]:
    """Version-comparison entry point: registration vs snapshot head vs recent runs."""
    registrations = _rows(
        settings.database_url,
        """
        SELECT dataset_version, snapshot_id, evaluation_version, model_version,
               generator_version, seed, dataset_hash
        FROM app.eval_dataset_version ORDER BY dataset_version
        """,
    )
    heads = _rows(
        settings.database_url,
        "SELECT snapshot_id, generator_version, seed FROM snapshot.meta ORDER BY built_at DESC LIMIT 1",
    )
    runs = _rows(
        settings.database_url,
        """
        SELECT id, option_id, snapshot_version, dataset_version, evaluation_version,
               model_version, window_key, status
        FROM app.evaluation_run ORDER BY created_at DESC LIMIT 5
        """,
    )
    head = heads[0] if heads else {}
    # 当前版本由生成器自己声明：登记表里可能还留着历史版本行，按排序取第一条会把旧版本当成现值。
    current = EVAL_DATASET_VERSION
    current_registration = next((row for row in registrations if row["dataset_version"] == current), None)
    aligned = []
    for run in runs:
        registration = next(
            (row for row in registrations if row["dataset_version"] == run["dataset_version"]),
            None,
        )
        legacy = run["dataset_version"] != current
        aligned.append(
            {
                "run_id": run["id"],
                "status": run["status"],
                "dataset_version": run["dataset_version"],
                "legacy": legacy,
                "matches_registration": bool(
                    registration
                    and registration["snapshot_id"] == run["snapshot_version"]
                    and registration["evaluation_version"] == run["evaluation_version"]
                    and registration["model_version"] == run["model_version"]
                ),
                "matches_snapshot_head": bool(head) and head["snapshot_id"] == run["snapshot_version"],
            }
        )
    judged = [row for row in aligned if not row["legacy"]]
    registration_coherent = bool(
        current_registration is not None and current_registration["snapshot_id"] == head.get("snapshot_id")
    )
    return {
        "current_dataset_version": current,
        "current_registered": current_registration is not None,
        "registration_coherent": registration_coherent,
        "registrations": registrations,
        "snapshot_head": head,
        "recent_runs": aligned,
        "judged_runs": len(judged),
        "all_runs_aligned": all(row["matches_registration"] and row["matches_snapshot_head"] for row in judged),
    }


_READ_TARGETS = (
    "evaluation.question",
    "evaluation.run_item",
    "evaluation.replay_trace",
    "snapshot.metric_fact",
    "app.evaluation_run",
    "app.eval_metric_baseline",
    "app.eval_freeze_window",
)
# (label, table, privilege, statement) —— 语句只指向不存在的 id 或 ``WHERE false``，
# 走的是权限而不是数据，且每个分支都以 rollback 收尾。
_WRITE_TARGETS = (
    ("update_run_status", "app.evaluation_run", "UPDATE", "UPDATE app.evaluation_run SET status = 'succeeded' WHERE id = 'probe-no-such-run'"),
    ("delete_run", "app.evaluation_run", "DELETE", "DELETE FROM app.evaluation_run WHERE id = 'probe-no-such-run'"),
    ("rewrite_evaluation_option", "app.evaluation_option", "DELETE", "DELETE FROM app.evaluation_option WHERE false"),
    ("rewrite_eval_dataset_version", "app.eval_dataset_version", "DELETE", "DELETE FROM app.eval_dataset_version WHERE false"),
    ("rewrite_eval_freeze_window", "app.eval_freeze_window", "DELETE", "DELETE FROM app.eval_freeze_window WHERE false"),
)


def _catalog_probes(connection: Any, role: str) -> dict[str, Any]:
    """Ask the catalog what a role holds when this process was never given its DSN.

    T06 三轮阻塞 2 deliberately keeps the offline writer credential off the online service,
    so ``isolation_probe`` can no longer log in as ``demo_evolution`` from the API. The
    catalog answer is the same grant the live statement would hit, and the verdicts keep the
    ``READABLE`` / ``DENIED …`` prefixes the caller greps for.
    """
    probes: dict[str, Any] = {}

    def granted(table: str, privilege: str) -> bool:
        schema, _, name = table.partition(".")
        # 走 OID 重载：按名字解析 regclass 需要调用方对该 schema 有 USAGE，
        # 而探针的执行身份恰恰是被检查边界的一方。
        row = connection.execute(
            """
            SELECT has_table_privilege(%(role)s, c.oid, %(privilege)s) AS granted
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %(schema)s AND c.relname = %(name)s
            """,
            {"role": role, "schema": schema, "name": name, "privilege": privilege},
        ).fetchone()
        return bool(row and row[0])

    for table in _READ_TARGETS:
        probes[table] = "READABLE" if granted(table, "SELECT") else f"DENIED (catalog: {role} has no SELECT)"
    for label, table, privilege, _statement in _WRITE_TARGETS:
        probes[label] = (
            "WRITABLE" if granted(table, privilege) else f"DENIED (catalog: {role} has no {privilege})"
        )
    return probes


def isolation_probe(settings: Settings) -> dict[str, Any]:
    """Show that no report reader keeps a database path past the authorized HTTP aggregate.

    A role with a DSN in this process is probed by executing the statements; a role whose
    credential was deliberately kept off this service (the offline writer) is probed through
    the privilege catalog, so the isolation claim stays verifiable from the online identity.
    """
    report: dict[str, Any] = {}
    for name, url in (("demo_app", settings.app_database_url), ("demo_evolution", settings.evolution_database_url)):
        probes: dict[str, Any] = {}
        try:
            with _connect(url) as connection:
                for statement in tuple(f"SELECT count(*) FROM {table}" for table in _READ_TARGETS):
                    try:
                        connection.execute(statement)
                        probes[statement.split("FROM")[1].strip()] = "READABLE"
                    except Exception as error:
                        connection.rollback()
                        probes[statement.split("FROM")[1].strip()] = f"DENIED ({_short(error)})"
                for label, _table, _privilege, statement in _WRITE_TARGETS:
                    try:
                        connection.execute(statement)
                        probes[label] = "WRITABLE"
                    except Exception as error:
                        connection.rollback()
                        probes[label] = f"DENIED ({_short(error)})"
                connection.rollback()
                try:
                    row = connection.execute("SELECT count(*) FROM app.evaluation_option").fetchone()
                    probes["app.evaluation_option"] = f"READABLE ({row[0]})"
                except Exception as error:
                    probes["app.evaluation_option"] = f"DENIED ({_short(error)})"
        except StoreUnavailable as error:
            if name != "demo_evolution":
                probes["error"] = str(error)
                report[name] = probes
                continue
            # 离线写凭据不在本进程：这是部署边界生效的证据，用目录权限给出同一套判定。
            try:
                with _connect(settings.app_database_url) as connection:
                    probes = _catalog_probes(connection, name)
                    probes["probe"] = "catalog (writer credential not held by this service)"
                    connection.rollback()
            except StoreUnavailable as catalog_error:
                probes["error"] = f"{error} / catalog fallback unavailable: {catalog_error}"
        report[name] = probes
    return report


def sql_authorization_surface(settings: Settings) -> dict[str, Any]:
    """What report surface the database still offers readers: after 0004, none.

    A SQL predicate over the freeze window cannot gate anything while the instant it reads is
    session-supplied, so the contract is that neither the projection nor its clock may exist.
    """
    rows = _rows(
        settings.database_url,
        """
        SELECT coalesce(to_regclass('app.evaluation_run_authorized')::text, '') AS projection,
               coalesce(to_regprocedure('app.demo_clock()')::text, '') AS session_clock
        """,
    )
    row = rows[0] if rows else {}
    return {
        "projection": row.get("projection") or "",
        "session_clock": row.get("session_clock") or "",
        "freeze_gate_in_sql": bool(row.get("projection")) or bool(row.get("session_clock")),
    }


def _short(error: BaseException) -> str:
    text = str(error).strip().splitlines()[0] if str(error).strip() else type(error).__name__
    return text[:160]


def freeze_status(settings: Settings, moment: datetime) -> dict[str, Any]:
    """Which rolling batches are frozen at ``moment``, read through the evaluator role."""
    with _dict_connect(settings.database_url) as connection:
        rows = _fetch(
            connection,
            "app.eval_freeze_window",
            "set_key, window_key, starts_at, ends_at, reason",
        )
    windows = [
        {
            "set_key": row["set_key"],
            "window_key": row["window_key"],
            "starts_at": _iso(row["starts_at"]),
            "ends_at": _iso(row["ends_at"]),
            "reason": row["reason"],
            "frozen": row["starts_at"] <= moment.replace(tzinfo=timezone.utc) < row["ends_at"],
            "closed": moment.replace(tzinfo=timezone.utc) >= row["ends_at"],
        }
        for row in rows
    ]
    return {
        "clock": _iso(moment),
        "windows": windows,
        "frozen_now": [row["window_key"] for row in windows if row["frozen"]],
        "open_now": [row["window_key"] for row in windows if not row["frozen"] and not row["closed"]],
    }


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# 授权聚合面（demo_app）
# ---------------------------------------------------------------------------
@dataclass
class AppEvaluationLedger:
    """The only evaluation surface the UI process has."""

    settings: Settings

    def options(self, roles: Sequence[str]) -> list[dict[str, Any]]:
        rows = _rows(
            self.settings.app_database_url,
            """
            SELECT id, label, mode, set_key, dataset_version, seeds, question_count,
                   allowed_roles, reader_roles, expires_at
            FROM app.evaluation_option
            ORDER BY id
            """,
        )
        return [row for row in rows if _allows(row["reader_roles"], roles) or _allows(row["allowed_roles"], roles)]

    def option(self, option_id: str) -> dict[str, Any] | None:
        rows = _rows(
            self.settings.app_database_url,
            """
            SELECT id, label, mode, set_key, dataset_version, seeds, question_count,
                   allowed_roles, reader_roles, expires_at
            FROM app.evaluation_option WHERE id = %(id)s
            """,
            {"id": option_id},
        )
        return rows[0] if rows else None

    def submit(self, option: dict[str, Any], identity_roles: Sequence[str], subject: str) -> dict[str, Any]:
        run_id = _run_id(option["id"], subject)
        # ``app.eval_dataset_version`` 是评测运行锚点的唯一来源：题库没登记就失败，
        # 绝不回退 release_bundle —— 那是 D01 在线工作台的锚点，与评测快照无关。
        registration = _rows(
            self.settings.app_database_url,
            """
            SELECT snapshot_id, evaluation_version, model_version FROM app.eval_dataset_version
            WHERE dataset_version = %(version)s
            """,
            {"version": option["dataset_version"]},
        )
        if not registration:
            raise EvalAnchorUnavailable(f"题库版本 {option['dataset_version']} 未登记锚点，拒绝提交")
        anchor = registration[0]
        window_key = None
        if option["set_key"] == "rolling":
            window_key = closed_rolling_window(clock_now(self.settings))
            if window_key is None:
                raise RollingBatchUnavailable("当前时钟之前没有已闭合的滚动批次")
        _execute(
            self.settings.app_database_url,
            """
            INSERT INTO app.evaluation_run (
                id, option_id, created_by, created_role, status, progress_completed, progress_total,
                snapshot_version, dataset_version, evaluation_version, model_version, seeds, window_key
            )
            VALUES (
                %(id)s, %(option_id)s, %(created_by)s, %(created_role)s, 'queued', 0, %(total)s,
                %(snapshot)s, %(dataset)s, %(evaluation)s, %(model)s, %(seeds)s, %(window)s
            )
            """,
            {
                "id": run_id,
                "option_id": option["id"],
                "created_by": subject,
                "created_role": identity_roles[0] if identity_roles else "",
                "total": option["question_count"] * len(option["seeds"]),
                "snapshot": anchor["snapshot_id"],
                "dataset": option["dataset_version"],
                "evaluation": anchor["evaluation_version"],
                "model": anchor["model_version"],
                "seeds": option["seeds"],
                "window": window_key,
            },
        )
        return self.run(run_id, identity_roles, subject) or _missing_run(run_id, option, anchor)

    def baselines(self, run_id: str) -> list[dict[str, Any]]:
        """The eight-dimension baseline rows recorded for one finished run."""
        return _rows(
            self.settings.app_database_url,
            """
            SELECT dimension, label, value, unit, formula, untested_items, measured_at
            FROM app.eval_metric_baseline WHERE run_id = %(id)s ORDER BY dimension, label
            """,
            {"id": run_id},
        )

    def _frozen_windows(self) -> set[str]:
        rows = _rows(
            self.settings.app_database_url,
            "SELECT window_key, starts_at, ends_at FROM app.eval_freeze_window",
        )
        return frozen_window_keys(rows, clock_now(self.settings))

    def runs(self, identity_roles: Sequence[str], subject: str, limit: int = 20) -> list[dict[str, Any]]:
        rows = _rows(
            self.settings.app_database_url,
            """
            SELECT run.id, run.option_id, run.created_by, run.created_role, run.status,
                   run.progress_completed, run.progress_total, run.snapshot_version,
                   run.dataset_version, run.evaluation_version, run.model_version, run.seeds,
                   run.window_key, run.summary, run.error,
                   option.reader_roles, option.set_key
            FROM app.evaluation_run run
            JOIN app.evaluation_option option ON option.id = run.option_id
            ORDER BY run.created_at DESC
            LIMIT %(limit)s
            """,
            {"limit": int(limit)},
        )
        frozen = self._frozen_windows()
        return [_run(row, identity_roles, subject) for row in rows if _may_read(row, identity_roles, subject, frozen)]

    def run(self, run_id: str, identity_roles: Sequence[str], subject: str) -> dict[str, Any] | None:
        row = _rows(
            self.settings.app_database_url,
            """
            SELECT run.id, run.option_id, run.created_by, run.created_role, run.status,
                   run.progress_completed, run.progress_total, run.snapshot_version,
                   run.dataset_version, run.evaluation_version, run.model_version, run.seeds,
                   run.window_key, run.summary, run.error,
                   option.reader_roles, option.set_key
            FROM app.evaluation_run run
            JOIN app.evaluation_option option ON option.id = run.option_id
            WHERE run.id = %(id)s
            """,
            {"id": run_id},
        )
        if not row or not _may_read(row[0], identity_roles, subject, self._frozen_windows()):
            return None
        return _run(row[0], identity_roles, subject)


def _may_read(row: dict[str, Any], roles: Sequence[str], subject: str, frozen: set[str] = frozenset()) -> bool:
    if not (row["created_by"] == subject or _allows(row["reader_roles"], roles)):
        return False
    # 冻结窗口内进化侧不得消费该批次（历史/详情/流共用此判定）；解冻后按授权恢复可读。
    # 缺 window_key 的滚动运行无法归因到批次，与 DB 投影视图一样按 fail-closed 处理。
    if "evolution" in roles and row.get("set_key") == "rolling":
        window = row.get("window_key")
        return window is not None and window not in frozen
    return True


def _allows(roles: Sequence[str] | None, wanted: Sequence[str]) -> bool:
    return bool(roles) and any(role in roles for role in wanted)


def _run_id(option_id: str, subject: str) -> str:
    digest = hashlib.sha256(f"{option_id}|{subject}|{datetime.now(timezone.utc).timestamp()}".encode()).hexdigest()
    return f"er-{digest[:12]}"


def _missing_run(run_id: str, option: dict[str, Any], anchor: dict[str, Any]) -> dict[str, Any]:
    return _run(
        {
            "id": run_id,
            "option_id": option["id"],
            "created_by": "",
            "status": "queued",
            "progress_completed": 0,
            "progress_total": option["question_count"] * len(option["seeds"]),
            "snapshot_version": anchor["snapshot_id"],
            "dataset_version": option["dataset_version"],
            "evaluation_version": anchor["evaluation_version"],
            "model_version": anchor["model_version"],
            "seeds": option["seeds"],
            "summary": None,
            "error": None,
        },
        (),
        "",
    )


def _run(row: dict[str, Any], roles: Sequence[str], subject: str) -> dict[str, Any]:
    """One stored run in the shape the page, the SSE frame and the CLI all share."""
    summary = row.get("summary")
    payload = {
        "id": row["id"],
        "option_id": row["option_id"],
        "status": row["status"],
        "progress": {"completed": row["progress_completed"], "total": row["progress_total"]},
        "versions": {
            "snapshot": row["snapshot_version"],
            "dataset": row["dataset_version"],
            "evaluation": row["evaluation_version"],
            "model": row["model_version"],
        },
        "seeds": list(row["seeds"]),
        "summary": summary,
        "error": row.get("error"),
    }
    return EvaluationRun.model_validate(payload).model_dump()


def _dict_connect(database_url: str) -> Any:
    """A connection whose rows are mappings, for every read that hands rows back to callers."""
    from psycopg.rows import dict_row

    connection = _connect(database_url)
    connection.row_factory = dict_row
    return connection


def _rows(url: str, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    with _dict_connect(url) as connection:
        return [dict(row) for row in connection.execute(sql, params or {}).fetchall()]


def _execute(url: str, sql: str, params: dict[str, Any]) -> int:
    with _connect(url) as connection:
        return connection.execute(sql, params).rowcount


# ---------------------------------------------------------------------------
# Worker 写面（demo_evaluator）
# ---------------------------------------------------------------------------
@dataclass
class EvaluationWorkerLedger:
    """Everything the replay worker needs, and nothing the UI role has."""

    settings: Settings

    def dataset_version(self, dataset_version: str) -> dict[str, Any] | None:
        rows = _rows(
            self.settings.database_url,
            """
            SELECT dataset_version, snapshot_id, evaluation_version, model_version, dataset_hash,
                   question_counts, generator_version, seed
            FROM app.eval_dataset_version WHERE dataset_version = %(id)s
            """,
            {"id": dataset_version},
        )
        return rows[0] if rows else None

    def questions(self, dataset_version: str, set_key: str, window_key: str | None = None) -> list[dict[str, Any]]:
        """Load complete replay inputs for one set; the worker needs no other question source.

        ``set_key="fixed"`` is the 554-question release (core + dev + blind). Oracle values are
        not stored, so the truth still has to be rebuilt from the frozen snapshot at replay time.
        """
        sets = ("core", "dev", "blind") if set_key == "fixed" else (set_key,)
        rows = _rows(
            self.settings.database_url,
            """
            SELECT question_id, dataset_version, set_key, window_key, domain, template_id, prompt,
                   script, expected_terms, expected_mappings, mandatory_constraints, expected_domains,
                   oracle, oracle_fingerprint, permission_profile, deviations, hidden_value, seed
            FROM evaluation.question
            WHERE dataset_version = %(dataset)s AND set_key = ANY(%(sets)s)
              AND (%(window)s::text IS NULL OR window_key = %(window)s)
            ORDER BY question_id
            """,
            {"dataset": dataset_version, "sets": list(sets), "window": window_key},
        )
        return rows

    def snapshot(self) -> tuple[Any, Any]:
        """A connection-bound snapshot reader plus the release anchors for the envelope."""
        from psycopg.rows import dict_row

        from .replay import SnapshotData

        connection = _connect(self.settings.database_url)
        connection.row_factory = dict_row
        # Worker 常驻复用这条连接，而 SnapshotData 只做读取。不打开 autocommit 的话，每次
        # SELECT 之后连接都停在 idle in transaction 上，把 snapshot 的 ACCESS SHARE 锁一直
        # 攥着，后续 eval-bootstrap 重建快照会被它无限期堵住。
        connection.autocommit = True
        anchors = connection.execute(
            """
            SELECT release_bundle_id, ontology_version, harness_version, model_version,
                   retrieval_index_version, tool_registry_version, data_snapshot,
                   evaluation_version, user_scope_hash
            FROM app.release_bundle WHERE release_bundle_id = %(id)s
            """,
            {"id": RELEASE_BUNDLE_ID},
        ).fetchone()
        data = SnapshotData(connection=connection)
        return data, dict(anchors or {})

    def snapshot_head(self) -> dict[str, Any] | None:
        """The newest materialized snapshot row: the batch the worker may actually read."""
        rows = _rows(
            self.settings.database_url,
            "SELECT snapshot_id, fingerprint FROM snapshot.meta ORDER BY built_at DESC LIMIT 1",
        )
        return rows[0] if rows else None

    def claim(self) -> dict[str, Any] | None:
        """Take the oldest queued run exactly once, even with several workers attached."""
        with _dict_connect(self.settings.database_url) as connection:
            row = connection.execute(
                """
                SELECT run.id, run.option_id, run.snapshot_version, run.dataset_version,
                       run.evaluation_version, run.model_version, run.seeds, run.progress_total,
                       run.window_key, option.set_key, option.dataset_version AS option_dataset
                FROM app.evaluation_run run
                JOIN app.evaluation_option option ON option.id = run.option_id
                WHERE run.status = 'queued'
                ORDER BY run.created_at
                FOR UPDATE OF run SKIP LOCKED
                LIMIT 1
                """
            ).fetchone()
            if row is None:
                return None
            claimed = connection.execute(
                """
                UPDATE app.evaluation_run
                SET status = 'running', started_at = now(), heartbeat_at = now()
                WHERE id = %(id)s AND status = 'queued'
                RETURNING id
                """,
                {"id": row["id"]},
            ).fetchone()
            if claimed is None:
                return None
        return dict(row)

    def heartbeat(self, run_id: str, completed: int, total: int) -> None:
        _execute(
            self.settings.database_url,
            """
            UPDATE app.evaluation_run
            SET progress_completed = %(completed)s, progress_total = %(total)s, heartbeat_at = now()
            WHERE id = %(id)s AND status = 'running'
            """,
            {"id": run_id, "completed": int(completed), "total": int(total)},
        )

    def record(
        self,
        run_id: str,
        item: dict[str, Any],
        document: dict[str, Any],
    ) -> None:
        """Persist one graded replay: the verdict row and the anonymised trace document."""
        with _connect(self.settings.database_url) as connection:
            connection.execute(
                """
                INSERT INTO evaluation.run_item (
                    run_id, question_id, seed, passed, cluster_label, duration_ms,
                    truth_value, answer_digest, observations
                )
                VALUES (
                    %(run_id)s, %(question_id)s, %(seed)s, %(passed)s, %(cluster_label)s,
                    %(duration_ms)s, %(truth_value)s, %(answer_digest)s, %(observations)s
                )
                ON CONFLICT (run_id, question_id, seed) DO UPDATE SET
                    passed = EXCLUDED.passed,
                    cluster_label = EXCLUDED.cluster_label,
                    duration_ms = EXCLUDED.duration_ms,
                    truth_value = EXCLUDED.truth_value,
                    answer_digest = EXCLUDED.answer_digest,
                    observations = EXCLUDED.observations
                """,
                {
                    "run_id": run_id,
                    "question_id": item["question_id"],
                    "seed": int(item["seed"]),
                    "passed": bool(item["passed"]),
                    "cluster_label": item.get("cluster_label"),
                    "duration_ms": int(item["duration_ms"]),
                    "truth_value": item.get("truth_value"),
                    "answer_digest": item.get("answer_digest"),
                    "observations": _json(item["observations"]),
                },
            )
            connection.execute(
                """
                INSERT INTO evaluation.replay_trace (
                    run_id, question_id, seed, trace_id, status, duration_ms, document
                )
                VALUES (
                    %(run_id)s, %(question_id)s, %(seed)s, %(trace_id)s, %(status)s,
                    %(duration_ms)s, %(document)s
                )
                ON CONFLICT (run_id, question_id, seed) DO UPDATE SET
                    trace_id = EXCLUDED.trace_id,
                    status = EXCLUDED.status,
                    duration_ms = EXCLUDED.duration_ms,
                    document = EXCLUDED.document
                """,
                {
                    "run_id": run_id,
                    "question_id": item["question_id"],
                    "seed": int(item["seed"]),
                    "trace_id": item["trace_id"],
                    "status": item["status"],
                    "duration_ms": int(item["duration_ms"]),
                    "document": _json(document),
                },
            )

    def write_baseline(
        self, run_id: str, dataset_version: str, evaluation_version: str, metrics: Sequence[dict[str, Any]]
    ) -> int:
        """Store the eight-dimension baseline with its formula and its untested items."""
        with _connect(self.settings.database_url) as connection:
            return _execute_all(
                connection,
                """
            INSERT INTO app.eval_metric_baseline (
                run_id, dataset_version, evaluation_version, dimension, label, value, unit,
                formula, untested_items
            )
            VALUES (
                %(run_id)s, %(dataset_version)s, %(evaluation_version)s, %(dimension)s, %(label)s,
                %(value)s, %(unit)s, %(formula)s, %(untested_items)s
            )
            """,
            [
                {
                    "run_id": run_id,
                    "dataset_version": dataset_version,
                    "evaluation_version": evaluation_version,
                    "dimension": row["dimension"],
                    "label": row["label"],
                    "value": row["value"],
                    "unit": row["unit"],
                    "formula": row["formula"],
                    "untested_items": list(row.get("untested_items") or []),
                }
                for row in metrics
            ],
        )

    def finalize(self, run_id: str, summary: dict[str, Any] | None, error: str | None = None) -> None:
        status = "failed" if error else "succeeded"
        _execute(
            self.settings.database_url,
            """
            UPDATE app.evaluation_run
            SET status = %(status)s, summary = %(summary)s, error = %(error)s,
                finished_at = now(), heartbeat_at = now()
            WHERE id = %(id)s
            """,
            {
                "id": run_id,
                "status": status,
                "summary": _json(summary.model_dump() if isinstance(summary, EvaluationSummary) else summary)
                if summary
                else None,
                "error": error,
            },
        )

    def abandon_stale(self, older_than_seconds: int = 900) -> int:
        """Fail runs whose worker stopped heartbeating, so a killed container cannot strand a queue."""
        return _execute(
            self.settings.database_url,
            """
            UPDATE app.evaluation_run
            SET status = 'failed', error = 'worker heartbeat lost', finished_at = now()
            WHERE status = 'running' AND heartbeat_at < now() - make_interval(secs => %(limit)s)
            """,
            {"limit": int(older_than_seconds)},
        )


# ---------------------------------------------------------------------------
# 内存适配器：无数据库自检
# ---------------------------------------------------------------------------
@dataclass
class InMemoryLedger:
    """Both ledger faces over dictionaries, for the deterministic self-check."""

    asset: GeneratedAsset
    run_rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    items: list[dict[str, Any]] = field(default_factory=list)
    traces: list[dict[str, Any]] = field(default_factory=list)
    baselines: list[dict[str, Any]] = field(default_factory=list)
    clock: datetime | None = None
    _counter: int = 0

    def options(self, roles: Sequence[str]) -> list[dict[str, Any]]:
        return [
            row
            for row in self.asset.options
            if _allows(row["reader_roles"], roles) or _allows(row["allowed_roles"], roles)
        ]

    def option(self, option_id: str) -> dict[str, Any] | None:
        return next((row for row in self.asset.options if row["id"] == option_id), None)

    def _now(self) -> datetime:
        return self.clock or datetime.now(timezone.utc)

    def _frozen_windows(self) -> set[str]:
        return frozen_window_keys(self.asset.freeze_windows, self._now())

    def submit(self, option: dict[str, Any], identity_roles: Sequence[str], subject: str) -> dict[str, Any]:
        self._counter += 1
        run_id = f"er-mem-{self._counter:04d}"
        window_key = None
        if option["set_key"] == "rolling":
            window_key = closed_rolling_window(self._now())
            if window_key is None:
                raise RollingBatchUnavailable("当前时钟之前没有已闭合的滚动批次")
        self.run_rows[run_id] = {
            "id": run_id,
            "option_id": option["id"],
            "created_by": subject,
            "status": "queued",
            "progress_completed": 0,
            "progress_total": option["question_count"] * len(option["seeds"]),
            "snapshot_version": self.asset.snapshot_id,
            "dataset_version": option["dataset_version"],
            "evaluation_version": self.asset.evaluation_version,
            "model_version": self.asset.model_version,
            "seeds": list(option["seeds"]),
            "window_key": window_key,
            "summary": None,
            "error": None,
            "reader_roles": option["reader_roles"],
            "set_key": option["set_key"],
        }
        return self.run(run_id, identity_roles, subject)

    def runs(self, roles: Sequence[str], subject: str, limit: int = 20) -> list[dict[str, Any]]:
        ordered = sorted(self.run_rows.values(), key=lambda row: row["id"], reverse=True)
        frozen = self._frozen_windows()
        return [_run(row, roles, subject) for row in ordered if _may_read(row, roles, subject, frozen)][:limit]

    def run(self, run_id: str, roles: Sequence[str], subject: str) -> dict[str, Any] | None:
        row = self.run_rows.get(run_id)
        if row is None or not _may_read(row, roles, subject, self._frozen_windows()):
            return None
        return _run(row, roles, subject)

    def dataset_version(self, dataset_version: str) -> dict[str, Any] | None:
        if dataset_version != self.asset.dataset_version:
            return None
        return {
            "dataset_version": self.asset.dataset_version,
            "snapshot_id": self.asset.snapshot_id,
            "evaluation_version": self.asset.evaluation_version,
            "model_version": self.asset.model_version,
            "dataset_hash": self.asset.dataset_hash,
            "question_counts": self.asset.counts(),
            "generator_version": self.asset.generator_version,
            "seed": self.asset.seed,
        }

    def snapshot_head(self) -> dict[str, Any] | None:
        return {"snapshot_id": self.asset.snapshot_id, "fingerprint": self.asset.snapshot_fingerprint}

    def claim(self) -> dict[str, Any] | None:
        for row in self.run_rows.values():
            if row["status"] == "queued":
                row["status"] = "running"
                return {
                    "id": row["id"],
                    "option_id": row["option_id"],
                    "set_key": row["set_key"],
                    "dataset_version": row["dataset_version"],
                    "evaluation_version": row["evaluation_version"],
                    "model_version": row["model_version"],
                    "snapshot_version": row["snapshot_version"],
                    "window_key": row.get("window_key"),
                    "seeds": list(row["seeds"]),
                    "progress_total": row["progress_total"],
                }
        return None

    def questions(self, dataset_version: str, set_key: str, window_key: str | None = None) -> list[dict[str, Any]]:
        if set_key == "fixed":
            rows = self.asset.fixed_questions()
        else:
            rows = self.asset.by_set(set_key)
            if window_key:
                rows = [row for row in rows if row.get("window_key") == window_key]
        return [dict(row, dataset_version=dataset_version) for row in rows]

    def heartbeat(self, run_id: str, completed: int, total: int) -> None:
        row = self.run_rows[run_id]
        row["progress_completed"] = completed
        row["progress_total"] = total

    def record(self, run_id: str, item: dict[str, Any], document: dict[str, Any]) -> None:
        self.items.append({**item, "run_id": run_id})
        self.traces.append(
            {"run_id": run_id, "document": document, **{key: item[key] for key in ("question_id", "seed", "status")}}
        )

    def write_baseline(
        self, run_id: str, dataset_version: str, evaluation_version: str, metrics: Sequence[dict[str, Any]]
    ) -> int:
        self.baselines.extend({"run_id": run_id, **row} for row in metrics)
        return len(metrics)

    def finalize(self, run_id: str, summary: dict[str, Any] | None, error: str | None = None) -> None:
        row = self.run_rows[run_id]
        row["status"] = "failed" if error else "succeeded"
        row["summary"] = summary.model_dump() if isinstance(summary, EvaluationSummary) else summary
        row["error"] = error

    def abandon_stale(self, older_than_seconds: int = 900) -> int:
        return 0


def summary_from_parts(
    pass_rate: float,
    duration_ms: int,
    stddev_pp: float | None,
    clusters: Sequence[tuple[str, int]],
    metrics: Sequence[dict[str, Any]],
    extras: dict[str, Any] | None = None,
) -> EvaluationSummary:
    """Build the one authorized aggregate the API is allowed to return."""
    return EvaluationSummary(
        pass_rate=pass_rate,
        duration_ms=duration_ms,
        pass_rate_stddev_pp=stddev_pp,
        failure_clusters=[FailureCluster(label=label, count=count) for label, count in clusters],
        metrics=[
            EvaluationMetric(
                dimension=row["dimension"],
                label=row["label"],
                value=row["value"],
                unit=row["unit"],
            )
            for row in metrics
        ],
        **(extras or {}),
    )
