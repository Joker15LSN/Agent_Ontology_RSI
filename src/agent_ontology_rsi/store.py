"""Trajectory persistence: partitioned Postgres storage plus an in-memory twin.

Both adapters satisfy the same :class:`RuntimeData` interface, so the run flow,
the isolation queue and the observation spool can be exercised without a
database and behave identically when one is present.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, Sequence

from pydantic import ValidationError

from .contracts import (
    DemoQuestion,
    IngestResult,
    QuarantinedTrace,
    SpooledObservation,
    Trajectory,
    TrajectoryRecord,
)
from .runtime import (
    DEFAULT_MIGRATION_DIR,
    DEFAULT_SEED_FILE,
    HARNESS_SEED_FILE,
    HARNESS_SEED_VERSION,
    load_seed_document,
    load_versioned_document,
    read_migrations,
)

ENVELOPE_KEY = "envelope"

# 迭代 5 补修：轨迹自带的来源列。谁能回放一条轨迹、某次运行该进哪个租户的经验，都按这几列
# 在服务端判定，不再从题目常量推断。历史行由迁移 0010 回填为 public，旧入口照常可读。
TRACE_PROVENANCE_COLUMNS = (
    "tenant",
    "owner_subject",
    "owner_role",
    "owner_department",
    "visibility",
    "effective_domains",
)


def trace_provenance(record: Any) -> dict[str, Any]:
    """The provenance of one ``TrajectoryRecord``, with the pre-iteration-5 defaults filled in.

    ``question_id`` travels with the columns because the versioned seed decides a row's boundary
    per question: an unattributed row is only bound by what its question declares, and which
    questions the seed governs at all is itself a seed fact.
    """
    return {
        "question_id": str(getattr(record, "question_id", "") or ""),
        "tenant": str(getattr(record, "tenant", "") or ""),
        "owner_subject": str(getattr(record, "owner_subject", "") or ""),
        "owner_role": str(getattr(record, "owner_role", "") or ""),
        "owner_department": str(getattr(record, "owner_department", "") or ""),
        "visibility": str(getattr(record, "visibility", "") or "public"),
        "effective_domains": [str(item) for item in (getattr(record, "effective_domains", ()) or ())],
    }


def provenance_columns(row: Mapping[str, Any]) -> dict[str, Any]:
    """Same defaults, read from a stored trajectory row instead of a record."""
    return {
        "question_id": str(row.get("question_id") or ""),
        "tenant": str(row.get("tenant") or ""),
        "owner_subject": str(row.get("owner_subject") or ""),
        "owner_role": str(row.get("owner_role") or ""),
        "owner_department": str(row.get("owner_department") or ""),
        "visibility": str(row.get("visibility") or "public"),
        "effective_domains": [str(item) for item in (row.get("effective_domains") or ())],
    }

BUNDLE_COLUMNS = (
    "release_bundle_id",
    "ontology_version",
    "harness_version",
    "model_version",
    "retrieval_index_version",
    "tool_registry_version",
    "data_snapshot",
    "evaluation_version",
    "user_scope_hash",
)


class StoreUnavailable(RuntimeError):
    """Raised when the backing store cannot be reached."""


@dataclass(frozen=True)
class QuestionRow:
    id: str
    prompt: str
    scenario: str
    demo_version: str
    bundle_id: str
    covers_events: tuple[str, ...]
    script: dict[str, Any]
    bundle: dict[str, str | None]

    def envelope_fields(self, trace_id: str) -> dict[str, Any]:
        """Serialized envelope keys for the bundle this question is bound to."""
        document: dict[str, Any] = {"trace_id": trace_id}
        for column in BUNDLE_COLUMNS:
            value = self.bundle.get(f"enterprise.{column}")
            if value is not None:
                document[f"enterprise.{column}"] = value
        return document


class RuntimeData(Protocol):
    """The single seam the runtime reads Demo business and trajectory data from."""

    def questions(self) -> list[DemoQuestion]: ...

    def question(self, question_id: str) -> QuestionRow | None: ...

    def browse_terms(self, query: str) -> dict[str, Any]: ...

    def resolve_semantics(self, concept_ids: Sequence[str]) -> dict[str, Any]: ...

    def contract_metric(
        self,
        region: str,
        signed_year: int,
        caliber: str,
    ) -> dict[str, Any]: ...

    def mandatory_constraint(self) -> dict[str, Any]: ...

    def hard_rule(self, tool: str) -> dict[str, Any] | None: ...

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]: ...

    def frozen_contract_metric(
        self,
        data_snapshot: str,
        region: str,
        signed_year: int,
        caliber: str,
    ) -> dict[str, Any]: ...

    def frozen_headcount_metric(
        self,
        data_snapshot: str,
        unit: str,
        period: str,
        caliber: str,
    ) -> dict[str, Any]: ...

    def org_unit(self, name: str) -> dict[str, Any] | None: ...

    def ingest(self, record: TrajectoryRecord) -> IngestResult: ...

    def trace(self, trace_id: str) -> dict[str, Any] | None: ...

    def recent_traces(self, limit: int = 20) -> list[dict[str, Any]]: ...

    def trace_origins(self, trace_ids: Sequence[str]) -> dict[str, dict[str, Any]]: ...

    def quarantined(self, limit: int = 20) -> list[QuarantinedTrace]: ...

    def spool_observation(
        self,
        trace_id: str | None,
        payload: dict[str, Any],
        error: str,
    ) -> None: ...

    def pending_observations(self, limit: int = 50) -> list[SpooledObservation]: ...

    def retry_observations(self, ids: Sequence[int], error: str) -> None: ...

    def resolve_observations(self, ids: Sequence[int]) -> None: ...

    def stats(self) -> dict[str, int]: ...


def validate_document(document: dict[str, Any]) -> tuple[Trajectory | None, str | None]:
    """Validate a raw trajectory document, returning the failure reason if any."""
    try:
        return Trajectory.model_validate(document), None
    except ValidationError as error:
        details = error.errors(include_input=False, include_url=False)
        if not details:
            return None, "unspecified contract violation"
        first = details[0]
        location = ".".join(str(part) for part in first.get("loc", ())) or "trajectory"
        return None, f"{location}: {first.get('msg', 'invalid')}"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


# One scoring rule for both adapters of the seam, so a browse result does not
# depend on which backend the run used.
EXACT_SCORE = 1.0
CONTAINS_SCORE = 0.8


def _needles(term: dict[str, Any]) -> list[str]:
    return [term.get("name", ""), *(term.get("aliases") or [])]


def _matches(term: dict[str, Any], query: str) -> bool:
    return any(needle and (query in needle or needle in query) for needle in _needles(term))


def _resolved(
    mappings: Sequence[dict[str, Any]],
    constraints: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    tracks = {"authoritative": 0, "adaptive": 0}
    for mapping in mappings:
        authority = mapping.get("authority")
        if authority in tracks:
            tracks[authority] += 1
    return {
        "mapping_ids": [mapping["mapping_id"] for mapping in mappings],
        "constraint_ids": [constraint["constraint_id"] for constraint in constraints],
        "track_breakdown": tracks,
        "mappings": list(mappings),
        "constraints": list(constraints),
    }


@dataclass
class _MemorySpool:
    trace_id: str | None
    payload: dict[str, Any]
    error: str
    created_at: str
    attempts: int = 1
    status: str = "pending"


@dataclass
class InMemoryStore:
    """Process-local adapter used by unit tests and DB-less self-checks."""

    seed_document: dict[str, Any] = field(default_factory=dict)
    # 迭代 5 的业务事实与发布包锚点单独成版本：demo-v1 文档逐字不动，两个平面在同一进程里
    # 各自校验版本号，读取面按行自身的 ``demo_version`` 报告来源。
    harness_document: dict[str, Any] = field(default_factory=dict)

    trajectories: dict[str, dict[str, Any]] = field(default_factory=dict)
    quarantine: list[QuarantinedTrace] = field(default_factory=list)
    spool: dict[int, _MemorySpool] = field(default_factory=dict)
    _next_spool_id: int = 0
    _next_quarantine_id: int = 0

    @classmethod
    def from_seed_file(
        cls,
        seed_file: Path = DEFAULT_SEED_FILE,
        harness_seed_file: Path = HARNESS_SEED_FILE,
    ) -> "InMemoryStore":
        harness: dict[str, Any] = {}
        if harness_seed_file.exists():
            harness = load_versioned_document(harness_seed_file, "harness_seed_version", HARNESS_SEED_VERSION)
        return cls(load_seed_document(seed_file), harness)

    def _documents(self) -> list[dict[str, Any]]:
        """Every versioned seed plane this adapter reads."""
        return [doc for doc in (self.seed_document, self.harness_document) if doc]

    def _rows(self, key: str) -> list[dict[str, Any]]:
        return [row for doc in self._documents() for row in doc.get(key, [])]

    @staticmethod
    def _version_of(row: dict[str, Any], document: dict[str, Any]) -> str:
        return str(row.get("demo_version") or document.get("demo_version") or document.get("harness_seed_version") or "")

    def _bundles(self) -> dict[str, dict[str, Any]]:
        return {bundle["release_bundle_id"]: bundle for bundle in self._rows("bundles")}

    def questions(self) -> list[DemoQuestion]:
        return [
            DemoQuestion(
                id=row["id"],
                prompt=row["prompt"],
                scenario=row["scenario"],
                demo_version=self._version_of(row, document),
                release_bundle_id=row["bundle_id"],
                covers_events=list(row.get("covers_events", [])),
            )
            for document in self._documents()
            for row in document.get("questions", [])
        ]

    def question(self, question_id: str) -> QuestionRow | None:
        for document in self._documents():
            for row in document.get("questions", []):
                if row["id"] != question_id:
                    continue
                bundle = self._bundles().get(row["bundle_id"], {})
                return QuestionRow(
                    id=row["id"],
                    prompt=row["prompt"],
                    scenario=row["scenario"],
                    demo_version=self._version_of(row, document),
                    bundle_id=row["bundle_id"],
                    covers_events=tuple(row.get("covers_events", [])),
                    script=row["script"],
                    bundle={f"enterprise.{key}": value for key, value in bundle.items()},
                )
        return None

    def browse_terms(self, query: str) -> dict[str, Any]:
        rows = [
            (term["concept_id"], EXACT_SCORE if query in _needles(term) else CONTAINS_SCORE)
            for term in self._rows("terms")
            if _matches(term, query)
        ]
        rows.sort(key=lambda row: (-row[1], row[0]))
        return {"returned_ids": [row[0] for row in rows], "scores": [row[1] for row in rows]}

    def resolve_semantics(self, concept_ids: Sequence[str]) -> dict[str, Any]:
        wanted = set(concept_ids)
        mappings = [mapping for mapping in self._rows("mappings") if mapping["concept_id"] in wanted]
        constraints = [
            constraint for constraint in self._rows("constraints") if constraint["concept_id"] in wanted
        ]
        return _resolved(mappings, constraints)

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        total = Decimal("0")
        rows = 0
        for contract in self._rows("contracts"):
            if contract["region"] != region or int(contract["signed_year"]) != int(signed_year):
                continue
            if caliber != "all" and contract["caliber"] != "signed":
                continue
            total += Decimal(str(contract["amount_wan"]))
            rows += 1
        return {"amount_wan": f"{total:.2f}", "contract_count": rows}

    def frozen_contract_metric(self, data_snapshot: str, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        # 内存态即版本化种子态：没有业务活写路径，冻结读与实况读同值。
        return self.contract_metric(region, signed_year, caliber)

    def frozen_headcount_metric(self, data_snapshot: str, unit: str, period: str, caliber: str) -> dict[str, Any]:
        return self.headcount_metric(unit, period, caliber)

    def mandatory_constraint(self) -> dict[str, Any]:
        for constraint in self._rows("constraints"):
            if constraint["severity"] == "blocker" and constraint.get("mandatory_caliber"):
                return {
                    "constraint_id": constraint["constraint_id"],
                    "mandatory_caliber": constraint["mandatory_caliber"],
                    "rule": constraint["rule"],
                }
        raise LookupError("seed has no mandatory caliber constraint")

    def hard_rule(self, tool: str) -> dict[str, Any] | None:
        for item in self._rows("hard_rules"):
            if item["tool"] != tool:
                continue
            return {
                **item,
                "constraint_id": item["rule_id"],
                "mandatory_caliber": item["mandatory_value"],
            }
        return None

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]:
        rows = [
            fact
            for fact in self._rows("headcount_facts")
            if fact["period"] == period and unit in (fact["department"], fact["region"])
            and (caliber == "all" or fact["caliber"] == caliber)
        ]
        return {
            "headcount": sum(int(fact["headcount"]) for fact in rows),
            "fact_count": len(rows),
            "departments": sorted({fact["department"] for fact in rows}),
        }

    def org_unit(self, name: str) -> dict[str, Any] | None:
        units = self._rows("org_units")
        for org in units:
            if org["name"] != name:
                continue
            children = sorted(child["name"] for child in units if child.get("parent_org_id") == org["org_id"])
            return {**org, "children": children}
        return None

    def ingest(self, record: TrajectoryRecord) -> IngestResult:
        trajectory, reason = validate_document(record.document)
        raw_trace_id = record.document.get(ENVELOPE_KEY, {}).get("trace_id")
        trace_id = raw_trace_id if isinstance(raw_trace_id, str) else None
        if trajectory is None or trace_id is None:
            self._next_quarantine_id += 1
            entry = QuarantinedTrace(
                id=self._next_quarantine_id,
                trace_id=trace_id,
                reason=reason or "missing trace_id",
                created_at=_utc_now().isoformat(),
                document=record.document,
            )
            self.quarantine.append(entry)
            return IngestResult(
                stored=False,
                trace_id=trace_id,
                quarantine_id=entry.id,
                reason=entry.reason,
            )
        self.trajectories[trace_id] = {
            "document": json.loads(trajectory.model_dump_json(by_alias=True)),
            "status": record.status,
            "created_at": _utc_now().isoformat(),
            "question_id": record.question_id,
            "prompt": record.prompt,
            "answer": record.answer,
            "model_mode": record.model_mode,
            "demo_version": record.demo_version,
            "duration_ms": record.duration_ms,
            **trace_provenance(record),
        }
        return IngestResult(stored=True, trace_id=trajectory.envelope.trace_id)

    def trace(self, trace_id: str) -> dict[str, Any] | None:
        entry = self.trajectories.get(trace_id)
        if entry is None:
            return None
        return {
            **entry["document"],
            **{key: value for key, value in entry.items() if key != "document"},
        }

    def recent_traces(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = sorted(
            self.trajectories.items(),
            key=lambda item: item[1]["created_at"],
            reverse=True,
        )[:limit]
        return [
            {
                **entry["document"],
                "trace_id": trace_id,
                **{key: value for key, value in entry.items() if key != "document"},
            }
            for trace_id, entry in rows
        ]

    def trace_origins(self, trace_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """批量取来源列：投影一批证据引用时不该逐条回库，读不到的 id 直接缺席。"""
        out: dict[str, dict[str, Any]] = {}
        for trace_id in trace_ids:
            entry = self.trajectories.get(str(trace_id))
            if entry is not None:
                out[str(trace_id)] = provenance_columns(entry)
        return out

    def quarantined(self, limit: int = 20) -> list[QuarantinedTrace]:
        return list(reversed(self.quarantine[-limit:]))

    def spool_observation(
        self,
        trace_id: str | None,
        payload: dict[str, Any],
        error: str,
    ) -> None:
        self._next_spool_id += 1
        self.spool[self._next_spool_id] = _MemorySpool(
            trace_id=trace_id,
            payload=payload,
            error=error,
            created_at=_utc_now().isoformat(),
        )

    def pending_observations(self, limit: int = 50) -> list[SpooledObservation]:
        pending = [
            SpooledObservation(
                id=identifier,
                trace_id=entry.trace_id,
                attempts=entry.attempts,
                last_error=entry.error,
                created_at=entry.created_at,
                payload=entry.payload,
            )
            for identifier, entry in sorted(self.spool.items())
            if entry.status == "pending"
        ]
        return pending[:limit]

    def retry_observations(self, ids: Sequence[int], error: str) -> None:
        for identifier in ids:
            entry = self.spool.get(identifier)
            if entry is not None:
                entry.attempts += 1
                entry.error = error

    def resolve_observations(self, ids: Sequence[int]) -> None:
        for identifier in ids:
            entry = self.spool.get(identifier)
            if entry is not None:
                entry.status = "flushed"

    def stats(self) -> dict[str, int]:
        return {
            "trajectories": len(self.trajectories),
            "trajectory_events": sum(len(entry["document"].get("events", [])) for entry in self.trajectories.values()),
            "trajectory_partitions": len({entry["created_at"][:7] for entry in self.trajectories.values()}),
            "quarantined": len(self.quarantine),
            "spool_pending": sum(1 for entry in self.spool.values() if entry.status == "pending"),
            "spool_flushed": sum(1 for entry in self.spool.values() if entry.status == "flushed"),
            "questions": len(self._rows("questions")),
        }


def _execute_all(connection: Any, sql: str, rows: Sequence[dict[str, Any]]) -> None:
    """Run one statement per mapping.

    psycopg only batches *positional* parameters, and every statement here uses
    named placeholders for readability, so the loop is the supported form.
    """
    for row in rows:
        connection.execute(sql, row)


class PostgresStore:
    """Partitioned trajectory storage with an isolation queue and a spool."""

    def __init__(
        self,
        database_url: str,
        migration_dir: Path = DEFAULT_MIGRATION_DIR,
        seed_file: Path = DEFAULT_SEED_FILE,
        harness_seed_file: Path = HARNESS_SEED_FILE,
    ) -> None:
        if not database_url:
            raise StoreUnavailable("DATABASE_URL is not configured")
        self._database_url = database_url
        self._migration_dir = migration_dir
        self._seed_file = seed_file
        self._harness_seed_file = harness_seed_file

    def _connect(self) -> Any:
        import psycopg

        try:
            return psycopg.connect(self._database_url, connect_timeout=5)
        except psycopg.Error as error:
            raise StoreUnavailable("PostgreSQL is unavailable") from error

    def bootstrap(self) -> dict[str, int]:
        """Apply every migration, then reload the versioned Demo seed."""
        applied = 0
        with self._connect() as connection:
            for name, sql in read_migrations(self._migration_dir):
                connection.execute(sql)
                applied += 1
            counts = self._seed_locked(connection)
        return {"migrations": applied, **counts}

    def _seed_locked(self, connection: Any) -> dict[str, int]:
        document = load_seed_document(self._seed_file)
        demo_version = document["demo_version"]

        _execute_all(
            connection,
            """
            INSERT INTO app.release_bundle (
                release_bundle_id, ontology_version, harness_version, model_version,
                retrieval_index_version, tool_registry_version, data_snapshot,
                evaluation_version, user_scope_hash
            )
            VALUES (
                %(release_bundle_id)s, %(ontology_version)s, %(harness_version)s,
                %(model_version)s, %(retrieval_index_version)s,
                %(tool_registry_version)s, %(data_snapshot)s, %(evaluation_version)s,
                %(user_scope_hash)s
            )
            ON CONFLICT (release_bundle_id) DO UPDATE SET
                ontology_version = EXCLUDED.ontology_version,
                harness_version = EXCLUDED.harness_version,
                model_version = EXCLUDED.model_version,
                retrieval_index_version = EXCLUDED.retrieval_index_version,
                tool_registry_version = EXCLUDED.tool_registry_version,
                data_snapshot = EXCLUDED.data_snapshot,
                evaluation_version = EXCLUDED.evaluation_version,
                user_scope_hash = EXCLUDED.user_scope_hash
            """,
            list(document["bundles"]),
        )

        connection.execute("DELETE FROM app.demo_question")
        _execute_all(
            connection,
            "INSERT INTO app.demo_question "
            "(id, prompt, scenario, demo_version, bundle_id, script, covers_events) "
            "VALUES (%(id)s, %(prompt)s, %(scenario)s, %(demo_version)s, "
            "%(bundle_id)s, %(script)s::jsonb, %(covers_events)s)",
            [
                {
                    "id": row["id"],
                    "prompt": row["prompt"],
                    "scenario": row["scenario"],
                    "demo_version": demo_version,
                    "bundle_id": row["bundle_id"],
                    "script": json.dumps(row["script"], ensure_ascii=False),
                    "covers_events": list(row.get("covers_events", [])),
                }
                for row in document["questions"]
            ],
        )

        connection.execute("DELETE FROM app.demo_constraint")
        connection.execute("DELETE FROM app.demo_mapping")
        connection.execute("DELETE FROM app.demo_term")
        _execute_all(
            connection,
            "INSERT INTO app.demo_term (concept_id, name, aliases, kind) "
            "VALUES (%(concept_id)s, %(name)s, %(aliases)s, %(kind)s)",
            list(document["terms"]),
        )
        _execute_all(
            connection,
            "INSERT INTO app.demo_mapping "
            "(mapping_id, concept_id, expression, authority) "
            "VALUES (%(mapping_id)s, %(concept_id)s, %(expression)s, %(authority)s)",
            list(document["mappings"]),
        )
        _execute_all(
            connection,
            "INSERT INTO app.demo_constraint "
            "(constraint_id, concept_id, rule, severity, mandatory_caliber) "
            "VALUES (%(constraint_id)s, %(concept_id)s, %(rule)s, %(severity)s, "
            "%(mandatory_caliber)s)",
            list(document["constraints"]),
        )

        connection.execute("DELETE FROM app.demo_contract")
        _execute_all(
            connection,
            """
            INSERT INTO app.demo_contract
                (contract_id, region, signed_year, amount_wan, caliber, owner_name,
                 contact_email, employee_no)
            VALUES (%(contract_id)s, %(region)s, %(signed_year)s, %(amount_wan)s,
                    %(caliber)s, %(owner_name)s, %(contact_email)s, %(employee_no)s)
            """,
            list(document["contracts"]),
        )

        harness = self._seed_harness(connection)

        connection.execute(
            "INSERT INTO app.seed_run (demo_version, applied_at) "
            "VALUES (%(demo_version)s, now()) "
            "ON CONFLICT (demo_version) DO UPDATE SET applied_at = now()",
            {"demo_version": demo_version},
        )
        if harness is not None:
            connection.execute(
                "INSERT INTO app.seed_run (demo_version, applied_at) "
                "VALUES (%(demo_version)s, now()) "
                "ON CONFLICT (demo_version) DO UPDATE SET applied_at = now()",
                {"demo_version": harness["version"]},
            )
        return {
            "questions": len(document["questions"]) + (harness or {"questions": 0})["questions"],
            "bundles": len(document["bundles"]) + (harness or {"bundles": 0})["bundles"],
            "contracts": len(document["contracts"]),
        }

    def _seed_harness(self, connection: Any) -> dict[str, int] | None:
        """Apply the iteration-5 asset plane on top of the workbench seed.

        The harness plane owns its own version anchor (``harness-v1``) and its own
        business-fact tables; only the ontology read rows — terms, mappings and the
        non-mandatory constraint declaration — join the shared read surface, because a
        run browses one concept list regardless of which plane described it.  A missing
        file means the image predates iteration 5, so the D01–D04 seed stays valid.
        """
        if not self._harness_seed_file.exists():
            return None
        document = load_versioned_document(self._harness_seed_file, "harness_seed_version", HARNESS_SEED_VERSION)
        version = document["harness_seed_version"]

        _execute_all(
            connection,
            """
            INSERT INTO app.release_bundle (
                release_bundle_id, ontology_version, harness_version, model_version,
                retrieval_index_version, tool_registry_version, data_snapshot,
                evaluation_version, user_scope_hash
            )
            VALUES (
                %(release_bundle_id)s, %(ontology_version)s, %(harness_version)s,
                %(model_version)s, %(retrieval_index_version)s,
                %(tool_registry_version)s, %(data_snapshot)s, %(evaluation_version)s,
                %(user_scope_hash)s
            )
            ON CONFLICT (release_bundle_id) DO UPDATE SET
                ontology_version = EXCLUDED.ontology_version,
                harness_version = EXCLUDED.harness_version,
                model_version = EXCLUDED.model_version,
                retrieval_index_version = EXCLUDED.retrieval_index_version,
                tool_registry_version = EXCLUDED.tool_registry_version,
                data_snapshot = EXCLUDED.data_snapshot,
                evaluation_version = EXCLUDED.evaluation_version,
                user_scope_hash = EXCLUDED.user_scope_hash
            """,
            list(document["bundles"]),
        )

        connection.execute("DELETE FROM app.demo_question WHERE demo_version = %(version)s", {"version": version})
        _execute_all(
            connection,
            "INSERT INTO app.demo_question "
            "(id, prompt, scenario, demo_version, bundle_id, script, covers_events) "
            "VALUES (%(id)s, %(prompt)s, %(scenario)s, %(demo_version)s, "
            "%(bundle_id)s, %(script)s::jsonb, %(covers_events)s)",
            [
                {
                    "id": row["id"],
                    "prompt": row["prompt"],
                    "scenario": row["scenario"],
                    "demo_version": row.get("demo_version", version),
                    "bundle_id": row["bundle_id"],
                    "script": json.dumps(row["script"], ensure_ascii=False),
                    "covers_events": list(row.get("covers_events", [])),
                }
                for row in document["questions"]
            ],
        )

        _execute_all(
            connection,
            "INSERT INTO app.demo_term (concept_id, name, aliases, kind) "
            "VALUES (%(concept_id)s, %(name)s, %(aliases)s, %(kind)s) "
            "ON CONFLICT (concept_id) DO UPDATE SET "
            "name = EXCLUDED.name, aliases = EXCLUDED.aliases, kind = EXCLUDED.kind",
            list(document.get("terms", [])),
        )
        _execute_all(
            connection,
            "INSERT INTO app.demo_mapping "
            "(mapping_id, concept_id, expression, authority) "
            "VALUES (%(mapping_id)s, %(concept_id)s, %(expression)s, %(authority)s) "
            "ON CONFLICT (mapping_id) DO UPDATE SET "
            "expression = EXCLUDED.expression, authority = EXCLUDED.authority",
            list(document.get("mappings", [])),
        )
        _execute_all(
            connection,
            "INSERT INTO app.demo_constraint "
            "(constraint_id, concept_id, rule, severity, mandatory_caliber) "
            "VALUES (%(constraint_id)s, %(concept_id)s, %(rule)s, %(severity)s, "
            "%(mandatory_caliber)s) "
            "ON CONFLICT (constraint_id) DO UPDATE SET "
            "rule = EXCLUDED.rule, severity = EXCLUDED.severity, "
            "mandatory_caliber = EXCLUDED.mandatory_caliber",
            list(document.get("constraints", [])),
        )

        connection.execute("DELETE FROM harness.org_unit")
        _execute_all(
            connection,
            "INSERT INTO harness.org_unit "
            "(org_id, kind, name, parent_org_id, region, tenant, positions) "
            "VALUES (%(org_id)s, %(kind)s, %(name)s, %(parent_org_id)s, %(region)s, "
            "%(tenant)s, %(positions)s)",
            [
                {
                    "org_id": row["org_id"],
                    "kind": row["kind"],
                    "name": row["name"],
                    "parent_org_id": row.get("parent_org_id"),
                    "region": row.get("region"),
                    "tenant": row.get("tenant"),
                    "positions": row.get("positions"),
                }
                for row in document.get("org_units", [])
            ],
        )

        connection.execute("DELETE FROM harness.headcount_fact")
        _execute_all(
            connection,
            "INSERT INTO harness.headcount_fact "
            "(fact_id, department, region, period, caliber, headcount) "
            "VALUES (%(fact_id)s, %(department)s, %(region)s, %(period)s, %(caliber)s, "
            "%(headcount)s)",
            [
                {
                    "fact_id": row["fact_id"],
                    "department": row["department"],
                    "region": row["region"],
                    "period": row["period"],
                    "caliber": row["caliber"],
                    "headcount": int(row["headcount"]),
                }
                for row in document.get("headcount_facts", [])
            ],
        )

        connection.execute("DELETE FROM harness.hard_rule")
        _execute_all(
            connection,
            "INSERT INTO harness.hard_rule "
            "(rule_id, domain, concept_id, tool, mandatory_field, mandatory_value, "
            "statement, mirror_source) "
            "VALUES (%(rule_id)s, %(domain)s, %(concept_id)s, %(tool)s, "
            "%(mandatory_field)s, %(mandatory_value)s, %(statement)s, %(mirror_source)s)",
            [
                {
                    "rule_id": row["rule_id"],
                    "domain": row["domain"],
                    "concept_id": row["concept_id"],
                    "tool": row["tool"],
                    "mandatory_field": row["mandatory_field"],
                    "mandatory_value": row["mandatory_value"],
                    "statement": row["statement"],
                    "mirror_source": row.get("mirror_source"),
                }
                for row in document.get("hard_rules", [])
            ],
        )
        return {
            "version": version,
            "questions": len(document["questions"]),
            "bundles": len(document["bundles"]),
        }

    def questions(self) -> list[DemoQuestion]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, prompt, scenario, demo_version, bundle_id, covers_events "
                "FROM app.demo_question ORDER BY id",
            ).fetchall()
        return [
            DemoQuestion(
                id=row[0],
                prompt=row[1],
                scenario=row[2],
                demo_version=row[3],
                release_bundle_id=row[4],
                covers_events=list(row[5]),
            )
            for row in rows
        ]

    def question(self, question_id: str) -> QuestionRow | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT q.id, q.prompt, q.scenario, q.demo_version, q.bundle_id,
                       q.covers_events, q.script,
                       b.ontology_version, b.harness_version, b.model_version,
                       b.retrieval_index_version, b.tool_registry_version,
                       b.data_snapshot, b.evaluation_version, b.user_scope_hash
                FROM app.demo_question q
                JOIN app.release_bundle b ON b.release_bundle_id = q.bundle_id
                WHERE q.id = %s
                """,
                (question_id,),
            ).fetchone()
        if row is None:
            return None
        script = row[6]
        anchors = (row[4], *row[7:15])
        return QuestionRow(
            id=row[0],
            prompt=row[1],
            scenario=row[2],
            demo_version=row[3],
            bundle_id=row[4],
            covers_events=tuple(row[5]),
            script=script if isinstance(script, dict) else json.loads(script),
            bundle={f"enterprise.{column}": value for column, value in zip(BUNDLE_COLUMNS, anchors)},
        )

    def browse_terms(self, query: str) -> dict[str, Any]:
        # Every wildcard is a parameter: psycopg reserves '%' for placeholders,
        # so an inline '%' in the SQL is a parse error rather than a pattern.
        sql = """
            SELECT concept_id,
                   CASE WHEN name = %(query)s OR %(query)s = ANY(aliases)
                        THEN %(exact)s ELSE %(partial)s
                   END AS score
            FROM app.demo_term
            WHERE name LIKE %(pattern)s
               OR %(query)s LIKE concat(%(wild)s::text, name, %(wild)s::text)
               OR EXISTS (
                   SELECT 1 FROM unnest(aliases) AS alias
                   WHERE alias LIKE %(pattern)s
                      OR %(query)s LIKE concat(%(wild)s::text, alias, %(wild)s::text)
               )
            ORDER BY score DESC, concept_id
            LIMIT 10
        """
        with self._connect() as connection:
            rows = connection.execute(
                sql,
                {
                    "query": query,
                    "pattern": f"%{query}%",
                    "wild": "%",
                    "exact": EXACT_SCORE,
                    "partial": CONTAINS_SCORE,
                },
            ).fetchall()
        return {
            "returned_ids": [row[0] for row in rows],
            "scores": [round(float(row[1]), 4) for row in rows],
        }

    def resolve_semantics(self, concept_ids: Sequence[str]) -> dict[str, Any]:
        wanted = list(concept_ids)
        with self._connect() as connection:
            mappings = connection.execute(
                "SELECT mapping_id, concept_id, expression, authority "
                "FROM app.demo_mapping WHERE concept_id = ANY(%s) "
                "ORDER BY authority, mapping_id",
                (wanted,),
            ).fetchall()
            constraints = connection.execute(
                "SELECT constraint_id, concept_id, rule, severity, mandatory_caliber "
                "FROM app.demo_constraint WHERE concept_id = ANY(%s) "
                "ORDER BY constraint_id",
                (wanted,),
            ).fetchall()
        return _resolved(
            [
                {
                    "mapping_id": row[0],
                    "concept_id": row[1],
                    "expression": row[2],
                    "authority": row[3],
                }
                for row in mappings
            ],
            [
                {
                    "constraint_id": row[0],
                    "concept_id": row[1],
                    "rule": row[2],
                    "severity": row[3],
                    "mandatory_caliber": row[4],
                }
                for row in constraints
            ],
        )

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT COALESCE(SUM(amount_wan), 0)::numeric(14, 2), count(*)
                FROM app.demo_contract
                WHERE region = %(region)s
                  AND signed_year = %(signed_year)s
                  AND (%(caliber)s = 'all' OR caliber = 'signed')
                """,
                {"region": region, "signed_year": int(signed_year), "caliber": caliber},
            ).fetchone()
        return {"amount_wan": f"{Decimal(str(row[0])):.2f}", "contract_count": int(row[1])}

    def mandatory_constraint(self) -> dict[str, Any]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT constraint_id, mandatory_caliber, rule FROM app.demo_constraint "
                "WHERE severity = 'blocker' AND mandatory_caliber IS NOT NULL "
                "ORDER BY constraint_id LIMIT 1",
            ).fetchone()
        if row is None:
            raise LookupError("seed has no mandatory caliber constraint")
        return {"constraint_id": row[0], "mandatory_caliber": row[1], "rule": row[2]}

    def hard_rule(self, tool: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT rule_id, domain, concept_id, tool, mandatory_field, mandatory_value, "
                "statement, mirror_source FROM harness.hard_rule WHERE tool = %s",
                (tool,),
            ).fetchone()
        if row is None:
            return None
        return {
            "rule_id": row[0],
            "domain": row[1],
            "concept_id": row[2],
            "tool": row[3],
            "mandatory_field": row[4],
            "mandatory_value": row[5],
            "statement": row[6],
            "mirror_source": row[7],
            "constraint_id": row[0],
            "mandatory_caliber": row[5],
        }

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT department, sum(headcount), count(*) FROM harness.headcount_fact "
                "WHERE period = %(period)s AND %(unit)s IN (department, region) "
                "AND (%(caliber)s = 'all' OR caliber = %(caliber)s) "
                "GROUP BY department ORDER BY department",
                {"unit": unit, "period": period, "caliber": caliber},
            ).fetchall()
        return {
            "headcount": sum(int(row[1]) for row in rows),
            "fact_count": sum(int(row[2]) for row in rows),
            "departments": [str(row[0]) for row in rows],
        }

    def snapshot_manifest(self, data_snapshot: str) -> list[dict[str, Any]]:
        """冻结投影的登记内容（表 → 内容指纹 + 行数）。

        迭代 7 的联合发布证据要把「实际快照内容」一起绑定（§5.4），读取侧据此检出换绑；
        登记缺失时返回空清单而不是编造指纹。
        """
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT table_name, content_digest, row_count FROM frozen.snapshot_manifest"
                " WHERE data_snapshot = %(snapshot)s ORDER BY table_name",
                {"snapshot": data_snapshot},
            ).fetchall()
        return [
            {"table_name": str(row[0]), "content_digest": str(row[1] or ""), "row_count": int(row[2] or 0)}
            for row in rows
        ]

    def assert_frozen_snapshot(self, data_snapshot: str) -> None:
        """实况配对复验的起跑门：声明快照必须在冻结投影里成在，否则报可理解的失败。

        宁可拒绝出证据，也不拿 ``app.*`` 活表结果冒充 ``data_snapshot`` 口径——
        未冻结的"快照报告"就是不可复现报告。
        """
        with self._connect() as connection:
            missing = [
                table
                for table in ("frozen.demo_contract", "frozen.headcount_fact")
                if not connection.execute(
                    f"SELECT 1 FROM {table} WHERE data_snapshot = %s LIMIT 1", (data_snapshot,)
                ).fetchone()
            ]
        if missing:
            raise LookupError(
                f"声明的只读快照 {data_snapshot} 未冻结（{'、'.join(missing)} 无行）；"
                "先随 migrate 的 bootstrap 物化 frozen 投影再做实况配对复验——已登记的快照"
                "只在活表内容与登记指纹/行数完全相符时原样恢复，内容已变请按新 data_snapshot"
                "首冻，或从可信备份还原原内容"
            )

    def frozen_contract_metric(self, data_snapshot: str, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        self.assert_frozen_snapshot(data_snapshot)
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT COALESCE(SUM(amount_wan), 0)::numeric(14, 2), count(*)
                FROM frozen.demo_contract
                WHERE data_snapshot = %(snapshot)s
                  AND region = %(region)s
                  AND signed_year = %(signed_year)s
                  AND (%(caliber)s = 'all' OR caliber = 'signed')
                """,
                {"snapshot": data_snapshot, "region": region, "signed_year": int(signed_year), "caliber": caliber},
            ).fetchone()
        return {"amount_wan": f"{Decimal(str(row[0])):.2f}", "contract_count": int(row[1])}

    def frozen_headcount_metric(self, data_snapshot: str, unit: str, period: str, caliber: str) -> dict[str, Any]:
        self.assert_frozen_snapshot(data_snapshot)
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT department, sum(headcount), count(*) FROM frozen.headcount_fact "
                "WHERE data_snapshot = %(snapshot)s AND period = %(period)s AND %(unit)s IN (department, region) "
                "AND (%(caliber)s = 'all' OR caliber = %(caliber)s) "
                "GROUP BY department ORDER BY department",
                {"snapshot": data_snapshot, "unit": unit, "period": period, "caliber": caliber},
            ).fetchall()
        return {
            "headcount": sum(int(row[1]) for row in rows),
            "fact_count": sum(int(row[2]) for row in rows),
            "departments": [str(row[0]) for row in rows],
        }

    def org_unit(self, name: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT org_id, kind, name, parent_org_id, region, tenant, positions "
                "FROM harness.org_unit WHERE name = %s",
                (name,),
            ).fetchone()
            if row is None:
                return None
            children = [
                str(child[0])
                for child in connection.execute(
                    "SELECT name FROM harness.org_unit WHERE parent_org_id = %s ORDER BY name",
                    (row[0],),
                ).fetchall()
            ]
        return {
            "org_id": row[0],
            "kind": row[1],
            "name": row[2],
            "parent_org_id": row[3],
            "region": row[4],
            "tenant": row[5],
            "positions": row[6],
            "children": children,
        }

    def ingest(self, record: TrajectoryRecord) -> IngestResult:
        trajectory, reason = validate_document(record.document)
        raw_trace_id = record.document.get(ENVELOPE_KEY, {}).get("trace_id")
        trace_id = raw_trace_id if isinstance(raw_trace_id, str) else None
        created_at = _utc_now()
        with self._connect() as connection:
            if trajectory is None or trace_id is None:
                detail = reason or "missing trace_id"
                identifier = connection.execute(
                    "INSERT INTO app.trace_quarantine (trace_id, reason, document) "
                    "VALUES (%(trace_id)s, %(reason)s, %(document)s::jsonb) "
                    "RETURNING id",
                    {
                        "trace_id": trace_id,
                        "reason": detail,
                        "document": json.dumps(record.document, ensure_ascii=False),
                    },
                ).fetchone()[0]
                return IngestResult(
                    stored=False,
                    trace_id=trace_id,
                    quarantine_id=int(identifier or 0),
                    reason=detail,
                )

            envelope = json.dumps(
                trajectory.envelope.model_dump(mode="json", by_alias=True),
                ensure_ascii=False,
            )
            connection.execute(
                "SELECT app.ensure_partition('trajectory', %s), app.ensure_partition('trajectory_event', %s)",
                (created_at, created_at),
            )
            connection.execute(
                """
                INSERT INTO app.trajectory
                    (trace_id, created_at, question_id, prompt, answer, status,
                     model_mode, demo_version, duration_ms, envelope,
                     tenant, owner_subject, owner_role, owner_department, visibility, effective_domains)
                VALUES (%(trace_id)s, %(created_at)s, %(question_id)s, %(prompt)s,
                        %(answer)s, %(status)s, %(model_mode)s, %(demo_version)s,
                        %(duration_ms)s, %(envelope)s::jsonb,
                        %(tenant)s, %(owner_subject)s, %(owner_role)s, %(owner_department)s,
                        %(visibility)s, %(effective_domains)s::jsonb)
                ON CONFLICT (trace_id, created_at) DO NOTHING
                """,
                {
                    "trace_id": trajectory.envelope.trace_id,
                    "created_at": created_at,
                    "question_id": record.question_id,
                    "prompt": record.prompt,
                    "answer": record.answer,
                    "status": record.status,
                    "model_mode": record.model_mode,
                    "demo_version": record.demo_version,
                    "duration_ms": record.duration_ms,
                    "envelope": envelope,
                    **_insert_provenance(record),
                },
            )
            _execute_all(
                connection,
                """
                INSERT INTO app.trajectory_event
                    (trace_id, created_at, seq, name, payload)
                VALUES (%(trace_id)s, %(created_at)s, %(seq)s, %(name)s, %(payload)s::jsonb)
                ON CONFLICT DO NOTHING
                """,
                [
                    {
                        "trace_id": trajectory.envelope.trace_id,
                        "created_at": created_at,
                        "seq": index,
                        "name": event.name.value,
                        "payload": json.dumps(event.payload, ensure_ascii=False),
                    }
                    for index, event in enumerate(trajectory.events)
                ],
            )
        return IngestResult(stored=True, trace_id=trajectory.envelope.trace_id)

    def trace(self, trace_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            head = connection.execute(
                "SELECT created_at, question_id, prompt, answer, status, model_mode, "
                "demo_version, duration_ms, envelope, tenant, owner_subject, owner_role, "
                "owner_department, visibility, effective_domains "
                "FROM app.trajectory WHERE trace_id = %s "
                "ORDER BY created_at DESC LIMIT 1",
                (trace_id,),
            ).fetchone()
            if head is None:
                return None
            rows = connection.execute(
                "SELECT name, payload FROM app.trajectory_event WHERE trace_id = %s ORDER BY seq",
                (trace_id,),
            ).fetchall()
        return {
            "envelope": _as_dict(head[8]),
            "events": [{"name": row[0], "payload": _as_dict(row[1])} for row in rows],
            "trace_id": trace_id,
            "created_at": head[0].isoformat(),
            "question_id": head[1],
            "prompt": head[2],
            "answer": head[3],
            "status": head[4],
            "model_mode": head[5],
            "demo_version": head[6],
            "duration_ms": int(head[7] or 0),
            **_row_provenance(head, 9),
        }

    def trace_origins(self, trace_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """一次取回一批证据引用的来源列：按行判定可见性，不该一条引用一次往返。

        同一 trace_id 可能落在多个分区行上（重放会补写），按时间升序覆盖后留下最近一次的盖章。
        """
        ids = [str(item) for item in trace_ids if str(item or "")]
        if not ids:
            return {}
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT trace_id, question_id, tenant, owner_subject, owner_role, "
                "owner_department, visibility, effective_domains "
                "FROM app.trajectory WHERE trace_id = ANY(%s) ORDER BY created_at",
                (ids,),
            ).fetchall()
        return {
            str(row[0]): provenance_columns(
                {
                    "question_id": row[1],
                    "tenant": row[2],
                    "owner_subject": row[3],
                    "owner_role": row[4],
                    "owner_department": row[5],
                    "visibility": row[6],
                    "effective_domains": row[7],
                }
            )
            for row in rows
        }

    def recent_traces(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as connection:
            heads = connection.execute(
                "SELECT trace_id, created_at, question_id, prompt, answer, status, "
                "model_mode, demo_version, duration_ms, envelope, tenant, owner_subject, "
                "owner_role, owner_department, visibility, effective_domains "
                "FROM app.trajectory ORDER BY created_at DESC LIMIT %s",
                (limit,),
            ).fetchall()
            rows: list[dict[str, Any]] = []
            for head in heads:
                events = connection.execute(
                    "SELECT name, payload FROM app.trajectory_event "
                    "WHERE trace_id = %s AND created_at = %s ORDER BY seq",
                    (head[0], head[1]),
                ).fetchall()
                rows.append(
                    {
                        "trace_id": head[0],
                        "created_at": head[1].isoformat(),
                        "question_id": head[2],
                        "prompt": head[3],
                        "answer": head[4],
                        "status": head[5],
                        "model_mode": head[6],
                        "demo_version": head[7],
                        "duration_ms": int(head[8] or 0),
                        "envelope": _as_dict(head[9]),
                        "events": [{"name": row[0], "payload": _as_dict(row[1])} for row in events],
                        **_row_provenance(head, 10),
                    },
                )
        return rows

    def quarantined(self, limit: int = 20) -> list[QuarantinedTrace]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, trace_id, reason, document, created_at FROM app.trace_quarantine ORDER BY id DESC LIMIT %s",
                (limit,),
            ).fetchall()
        return [
            QuarantinedTrace(
                id=row[0],
                trace_id=row[1],
                reason=row[2],
                document=_as_dict(row[3]),
                created_at=row[4].isoformat(),
            )
            for row in rows
        ]

    def spool_observation(
        self,
        trace_id: str | None,
        payload: dict[str, Any],
        error: str,
    ) -> None:
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO app.observation_spool "
                "(trace_id, payload, status, attempts, last_error) "
                "VALUES (%(trace_id)s, %(payload)s::jsonb, 'pending', 1, %(last_error)s)",
                {
                    "trace_id": trace_id,
                    "payload": json.dumps(payload, ensure_ascii=False),
                    "last_error": error[:500],
                },
            )

    def pending_observations(self, limit: int = 50) -> list[SpooledObservation]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, trace_id, attempts, last_error, created_at, payload "
                "FROM app.observation_spool WHERE status = 'pending' "
                "ORDER BY id LIMIT %s",
                (limit,),
            ).fetchall()
        return [
            SpooledObservation(
                id=row[0],
                trace_id=row[1],
                attempts=row[2],
                last_error=row[3],
                created_at=row[4].isoformat(),
                payload=_as_dict(row[5]),
            )
            for row in rows
        ]

    def retry_observations(self, ids: Sequence[int], error: str) -> None:
        if not ids:
            return
        with self._connect() as connection:
            connection.execute(
                "UPDATE app.observation_spool SET attempts = attempts + 1, last_error = %s WHERE id = ANY(%s)",
                (error[:500], list(ids)),
            )

    def resolve_observations(self, ids: Sequence[int]) -> None:
        if not ids:
            return
        with self._connect() as connection:
            connection.execute(
                "UPDATE app.observation_spool SET status = 'flushed', flushed_at = now() WHERE id = ANY(%s)",
                (list(ids),),
            )

    def stats(self) -> dict[str, int]:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT
                    (SELECT count(*) FROM app.trajectory),
                    (SELECT count(*) FROM app.trajectory_event),
                    (SELECT count(*) FROM pg_inherits i
                        JOIN pg_class c ON c.oid = i.inhrelid
                        JOIN pg_class p ON p.oid = i.inhparent
                        WHERE p.relname = 'trajectory'
                            AND p.relnamespace = 'app'::regnamespace),
                    (SELECT count(*) FROM app.trace_quarantine),
                    (SELECT count(*) FROM app.observation_spool
                        WHERE status = 'pending'),
                    (SELECT count(*) FROM app.observation_spool
                        WHERE status = 'flushed'),
                    (SELECT count(*) FROM app.demo_question)
                """,
            ).fetchone()
        keys = (
            "trajectories",
            "trajectory_events",
            "trajectory_partitions",
            "quarantined",
            "spool_pending",
            "spool_flushed",
            "questions",
        )
        return dict(zip(keys, (int(value) for value in row)))


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    return json.loads(value)


def _insert_provenance(record: Any) -> dict[str, Any]:
    provenance = trace_provenance(record)
    provenance.pop("question_id")  # already bound by the statement's own column
    domains = provenance.pop("effective_domains")
    provenance["effective_domains"] = json.dumps(domains, ensure_ascii=False)
    return provenance


def _row_provenance(row: Sequence[Any], offset: int) -> dict[str, Any]:
    """The six provenance columns, read positionally after the pre-iteration-5 columns."""
    domains = row[offset + 5]
    if isinstance(domains, str):
        domains = json.loads(domains)
    return {
        "tenant": str(row[offset] or ""),
        "owner_subject": str(row[offset + 1] or ""),
        "owner_role": str(row[offset + 2] or ""),
        "owner_department": str(row[offset + 3] or ""),
        "visibility": str(row[offset + 4] or "public"),
        "effective_domains": [str(item) for item in (domains or [])],
    }


def build_store(settings: Any) -> RuntimeData:
    if settings.store_backend == "memory":
        return InMemoryStore.from_seed_file(settings.seed_file, settings.harness_seed_file)
    return PostgresStore(
        settings.database_url,
        settings.migration_dir,
        settings.seed_file,
        settings.harness_seed_file,
    )
