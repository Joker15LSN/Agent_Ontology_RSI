"""Where experience entries live, for both the online reader and the offline builder.

Two adapters, one interface.  The JSONL file is what the unit tests, ``selfcheck`` and a
memory-backend container use; the ``experience.entry`` table is what the API serves in
Compose.  Both store the same :class:`~.contracts.Entry` document and neither decides
authorization — :mod:`agent_ontology_rsi.experience_center.grants` does that, so a row a
caller may not read is filtered by the same code path on both adapters.

The write half is opened only by the offline commands.  ``writer=False`` is the API's
identity, and it refuses ``replace_all`` in Python as well as relying on the column grants,
so an entry can never be created by a request even if a route were ever added by mistake.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence

from ..runtime import Settings
from .contracts import Entry, Evidence

ENTRIES_FILE = "entries.jsonl"
COLUMNS = (
    "entry_id",
    "stage",
    "kind",
    "title",
    "summary",
    "domains",
    "scope",
    "tenant",
    "department",
    "owner_subject",
    "evidence",
    "metrics",
    "promotion",
    "status",
    "source",
    "updated_at",
)


def decode(row: Mapping[str, Any]) -> Entry:
    evidence = tuple(
        Evidence(
            id=str(item.get("id") or ""),
            label=str(item.get("label") or ""),
            trace_id=(str(item["trace_id"]) if item.get("trace_id") else None),
        )
        for item in (row.get("evidence") or [])
    )
    promotion = row.get("promotion")
    return Entry(
        id=str(row["id"]),
        stage=str(row["stage"]),  # type: ignore[arg-type]
        kind=str(row.get("kind") or "episode"),
        title=str(row.get("title") or ""),
        summary=str(row.get("summary") or ""),
        domains=tuple(str(domain) for domain in (row.get("domains") or [])),
        scope=str(row.get("scope") or "public"),  # type: ignore[arg-type]
        updated_at=str(row.get("updated_at") or ""),
        tenant=str(row.get("tenant") or ""),
        department=str(row.get("department") or ""),
        owner_subject=str(row.get("owner_subject") or ""),
        evidence=evidence,
        metrics=dict(row.get("metrics") or {}),
        promotion=dict(promotion) if isinstance(promotion, Mapping) else None,
        status=str(row.get("status") or "open"),
        source=str(row.get("source") or "seed"),
    )


def encode(entry: Entry) -> dict[str, Any]:
    """The stored document for one entry, in the shape the leak scanner and adapter read."""
    return entry.as_dict()


class ExperienceStoreUnavailable(RuntimeError):
    """The experience plane is not reachable or not writable for this identity."""


class JsonlExperienceStore:
    """The file-backed adapter: one JSON object per line, newest write wins per id."""

    def __init__(self, experience_dir: Path | str, *, writer: bool = False) -> None:
        self.path = Path(experience_dir) / ENTRIES_FILE
        self.writer = writer

    def entries(self) -> list[Entry]:
        if not self.path.exists():
            return []
        latest: dict[str, Entry] = {}
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            latest[str(row["id"])] = decode(row)
        return sorted(latest.values(), key=lambda item: item.updated_at, reverse=True)

    def get(self, entry_id: str) -> Entry | None:
        return next((entry for entry in self.entries() if entry.id == entry_id), None)

    def replace_all(self, entries: Sequence[Entry]) -> int:
        if not self.writer:
            raise ExperienceStoreUnavailable("read-only experience identity cannot write entries")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lines = [json.dumps(encode(entry), ensure_ascii=False) for entry in entries]
        self.path.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        return len(lines)


class PostgresExperienceStore:
    """The Compose adapter: ``experience.entry`` under its own owner, read or write."""

    def __init__(self, dsn: str, *, writer: bool = False) -> None:
        self._dsn = dsn
        self._writer = writer

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(
            self._dsn,
            connect_timeout=5,
            row_factory=dict_row,
            autocommit=self._writer,
        ) as connection:
            yield connection

    def _select(self, where: str = "", params: tuple[Any, ...] = ()) -> list[Entry]:
        statement = f"SELECT {', '.join(COLUMNS)} FROM experience.entry {where} ORDER BY updated_at DESC"
        with self._connect() as connection:
            return [
                decode({**row, "id": row["entry_id"]})
                for row in connection.execute(statement, params).fetchall()
            ]

    def entries(self) -> list[Entry]:
        return self._select()

    def get(self, entry_id: str) -> Entry | None:
        rows = self._select("WHERE entry_id = %s", (entry_id,))
        return rows[0] if rows else None

    def replace_all(self, entries: Sequence[Entry]) -> int:
        if not self._writer:
            raise ExperienceStoreUnavailable("read-only experience identity cannot write entries")
        columns = ", ".join(COLUMNS)
        placeholders = ", ".join(["%s"] * len(COLUMNS))
        with self._connect() as connection:
            connection.execute("DELETE FROM experience.entry")
            for entry in entries:
                row = encode(entry)
                connection.execute(
                    f"INSERT INTO experience.entry ({columns}) VALUES ({placeholders})",
                    (
                        row["id"],
                        row["stage"],
                        row["kind"],
                        row["title"],
                        row["summary"],
                        list(row["domains"]),
                        row["scope"],
                        row["tenant"],
                        row["department"],
                        row["owner_subject"],
                        json.dumps(row["evidence"], ensure_ascii=False),
                        json.dumps(row["metrics"], ensure_ascii=False),
                        json.dumps(row["promotion"], ensure_ascii=False) if row["promotion"] else None,
                        row["status"],
                        row["source"],
                        row["updated_at"],
                    ),
                )
        return len(entries)


def make_store(settings: Settings, *, writer: bool = False) -> Any:
    """Composition root: ``experience.entry`` in Compose, the Demo file directory otherwise.

    Which identity opens the table *is* the write rule: the API passes the read-only page
    identity, and only the offline funnel passes ``writer=True``, which the migration is the
    only thing that gave DML to. Under the Postgres backend a writer request that has no
    ``ONTOLOGY_EVOLUTION_DATABASE_URL`` fails here instead of silently dropping to files —
    the online identity must not fake an offline write (T06 三轮阻塞 2).
    """
    if settings.store_backend == "postgres":
        if writer and not settings.evolution_database_url:
            raise ExperienceStoreUnavailable(
                "经验写侧需要 ONTOLOGY_EVOLUTION_DATABASE_URL（demo_evolution）："
                "请在 experience-funnel / evolution-writer / migrate 一次性进程内运行写命令。",
            )
        dsn = settings.evolution_database_url if writer else settings.app_database_url
        if dsn:
            return PostgresExperienceStore(dsn, writer=writer)
    return JsonlExperienceStore(settings.experience_dir, writer=writer)


__all__ = [
    "ENTRIES_FILE",
    "ExperienceStoreUnavailable",
    "JsonlExperienceStore",
    "PostgresExperienceStore",
    "decode",
    "encode",
    "make_store",
]
