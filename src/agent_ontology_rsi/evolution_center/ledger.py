"""迭代 6 候选/报告账本：内存种子与 PostgreSQL 两个适配器共用一套读面与状态机写面。

与 ``experience_center/repository.py`` 同一分工：谁是写入身份由组合根和迁移角色决定，
本模块只守状态机——``record_*`` 一律经 ``may_candidate_transition`` 校验，HTTP 面持有的
只读适配器（``writer=False``）在 Python 层与列权限层同时拒绝写入。

存储即文档：候选、配对报告、对齐行、门控运行都以完整 JSON 文档落账，读面解出的行
就是 ``contracts.projection_for`` 与 ``gate.GateInputs`` 直接消费的形状，验收可从任一侧
逐字段复算。``pareto`` 证据在读侧由候选池现算（seed 稳定派生，同一池永远同一前沿）。
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Iterator, Mapping, Sequence

from ..release_center.evidence import lock_evidence_txn
from ..runtime import EVOLUTION_SEED_VERSION, Settings, load_versioned_document
from .contracts import EvolutionFailure, InvalidEvidence, may_candidate_transition
from .pareto import build_pareto_evidence


class EvolutionLedgerUnavailable(EvolutionFailure):
    status = 500


@dataclass(frozen=True)
class SeedDocument:
    """版本化演化种子的解构：池、候选、报告、参考轨迹、门控运行、GitOps 发布定义。"""

    raw: Mapping[str, Any]

    @property
    def pool(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("candidate_pool") or []]

    @property
    def candidates(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("candidates") or []]

    @property
    def reports(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("paired_reports") or []]

    @property
    def references(self) -> dict[str, Any]:
        return dict(self.raw.get("reference_trajectories") or {})

    @property
    def gate_runs(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("gate_runs") or []]

    @property
    def releases(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("releases") or []]

    @property
    def bundles(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("release_bundles") or []]


def load_evolution_seed(settings: Settings) -> SeedDocument:
    document = load_versioned_document(settings.evolution_seed_file, "evolution_seed_version", EVOLUTION_SEED_VERSION)
    return SeedDocument(raw=document)


def with_pareto(candidate: dict[str, Any], pool: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """读侧现算 GEPA 证据：池条目按候选声明的域投影，采样父代由 (seed, id) 派生。"""
    if candidate.get("pareto") is not None:
        return candidate
    lineage = dict(candidate.get("lineage") or {})
    return {
        **candidate,
        "pareto": build_pareto_evidence(
            pool,
            list(candidate.get("domains") or []),
            self_id=str(candidate["id"]),
            parents=list(lineage.get("parents") or []),
            lineage=lineage,
            seed=int(candidate.get("seed") or 0),
        ),
    }


# ---------------------------------------------------------------------------
# 内存适配器：版本化种子直接作为账本初态
# ---------------------------------------------------------------------------
@dataclass
class InMemoryEvolutionLedger:
    pool: list[dict[str, Any]] = field(default_factory=list)
    candidates_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    reports: list[dict[str, Any]] = field(default_factory=list)
    alignments: list[dict[str, Any]] = field(default_factory=list)
    gate_runs: list[dict[str, Any]] = field(default_factory=list)
    writer: bool = True

    @classmethod
    def from_seed(cls, seed: SeedDocument, *, writer: bool = True) -> InMemoryEvolutionLedger:
        return cls(
            pool=seed.pool,
            candidates_by_id={str(row["id"]): row for row in seed.candidates},
            reports=[dict(row) for row in seed.reports],
            alignments=[dict(row) for row in (seed.raw.get("alignments") or [])],
            gate_runs=[dict(row) for row in seed.gate_runs],
            writer=writer,
        )

    # ---- 读面 ---------------------------------------------------------- #
    def candidates(self) -> list[dict[str, Any]]:
        ordered = sorted(self.candidates_by_id.values(), key=lambda row: str(row["id"]))
        return [self._detail(row) for row in ordered]

    def candidate(self, candidate_id: str) -> dict[str, Any] | None:
        row = self.candidates_by_id.get(candidate_id)
        return self._detail(row) if row else None

    def _detail(self, row: dict[str, Any]) -> dict[str, Any]:
        enriched = with_pareto(dict(row), self.pool)
        run = self.gate_run(str(row["id"]))
        enriched["gates"] = list(run["items"]) if run else []
        enriched["gate_status"] = run["status"] if run else None
        # report_ids 以账本现值为准：实况重跑落账的 release 报告要立刻可见，
        # 不接受候选行里那份可能已过时的静态清单。
        enriched["report_ids"] = sorted(
            str(report["id"])
            for report in self.reports
            if report.get("candidate_id") in (None, str(row["id"]))
        )
        return enriched

    def reports_for(self, candidate_id: str) -> list[dict[str, Any]]:
        return [
            dict(row)
            for row in self.reports
            if row.get("candidate_id") in (None, candidate_id)
        ]

    def alignments_for(self, candidate_id: str) -> list[dict[str, Any]]:
        return [dict(row) for row in self.alignments if row.get("candidate_id") == candidate_id]

    def gate_run(self, candidate_id: str) -> dict[str, Any] | None:
        runs = [row for row in self.gate_runs if row.get("candidate_id") == candidate_id]
        return dict(runs[-1]) if runs else None

    # ---- 受控写面（离线入口） -------------------------------------------- #
    def _guard_writer(self) -> None:
        if not self.writer:
            raise EvolutionLedgerUnavailable("只读演化身份不能写入账本")

    def _transition(self, candidate_id: str, to: str) -> dict[str, Any]:
        row = self.candidates_by_id.get(candidate_id)
        if row is None:
            raise InvalidEvidence(f"候选 {candidate_id} 不在账本内")
        current = str(row.get("status") or "proposed")
        if current == to:
            return row
        if not may_candidate_transition(current, to):
            raise InvalidEvidence(f"候选状态机不允许 {current} → {to}")
        row["status"] = to
        return row

    def record_alignment(self, candidate_id: str, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        self._guard_writer()
        candidate = self._transition(candidate_id, "aligned")
        self.alignments = [row for row in self.alignments if row.get("candidate_id") != candidate_id]
        self.alignments.extend(dict(row) for row in rows)
        return candidate

    def record_replay(
        self,
        candidate_id: str,
        *,
        alignments: Sequence[Mapping[str, Any]],
        actual: Mapping[str, Any],
    ) -> dict[str, Any]:
        self._guard_writer()
        candidate = self._transition(candidate_id, "replayed")
        self.alignments = [row for row in self.alignments if row.get("candidate_id") != candidate_id]
        self.alignments.extend(dict(row) for row in alignments)
        candidate["actual"] = dict(actual)
        return candidate

    def record_gate_run(self, candidate_id: str, run: Mapping[str, Any]) -> dict[str, Any]:
        self._guard_writer()
        status = str(run.get("status") or "reject")
        candidate = self._transition(candidate_id, "gated" if status == "pass" else "rejected")
        self.gate_runs = [row for row in self.gate_runs if row.get("candidate_id") != candidate_id]
        self.gate_runs.append({**dict(run), "candidate_id": candidate_id})
        return candidate

    def record_report(self, report: Mapping[str, Any]) -> None:
        self._guard_writer()
        row = dict(report)
        self.reports = [
            old for old in self.reports
            if not (old.get("candidate_id") == row.get("candidate_id") and (old.get("side"), old.get("set_key")) == (row.get("side"), row.get("set_key")))
        ]
        self.reports.append(row)


# ---------------------------------------------------------------------------
# PostgreSQL 适配器：schema evolution，读走 demo_release、写走离线身份
# ---------------------------------------------------------------------------
@dataclass
class PostgresEvolutionLedger:
    dsn: str
    pool: list[dict[str, Any]] = field(default_factory=list)
    writer: bool = False

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self.dsn, connect_timeout=5, row_factory=dict_row) as connection:
            yield connection

    def _guard_writer(self) -> None:
        if not self.writer:
            raise EvolutionLedgerUnavailable("只读演化身份不能写入账本")

    # ---- 读面 ---------------------------------------------------------- #
    def candidates(self) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute("SELECT document FROM evolution.candidate ORDER BY candidate_id").fetchall()
            report_index = self._report_index(connection)
        return [self._detail(dict(row["document"]), self.pool, report_index) for row in rows]

    def candidate(self, candidate_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT document FROM evolution.candidate WHERE candidate_id = %(id)s",
                {"id": candidate_id},
            ).fetchone()
            if row is None:
                return None
            report_index = self._report_index(connection)
        return self._detail(dict(row["document"]), self.pool, report_index)

    @staticmethod
    def _report_index(connection: Any) -> dict[str | None, list[str]]:
        rows = connection.execute("SELECT report_id, candidate_id FROM evolution.report ORDER BY report_id").fetchall()
        index: dict[str | None, list[str]] = {}
        for row in rows:
            index.setdefault(row["candidate_id"], []).append(str(row["report_id"]))
        return index

    def _detail(
        self, row: dict[str, Any], pool: Sequence[Mapping[str, Any]], report_index: Mapping[str | None, Sequence[str]]
    ) -> dict[str, Any]:
        enriched = with_pareto(row, pool)
        run = self.gate_run(str(row["id"]))
        enriched["gates"] = list(run["items"]) if run else []
        enriched["gate_status"] = run["status"] if run else None
        # 与内存适配器同口径：报告清单以账本现值为准，重跑落账后计数立刻反映在投影里。
        enriched["report_ids"] = sorted(
            list(report_index.get(None) or []) + list(report_index.get(str(row["id"])) or [])
        )
        return enriched

    def reports_for(self, candidate_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT document FROM evolution.report WHERE candidate_id IS NULL OR candidate_id = %(id)s ORDER BY report_id",
                {"id": candidate_id},
            ).fetchall()
        return [dict(row["document"]) for row in rows]

    def alignments_for(self, candidate_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT document FROM evolution.alignment WHERE candidate_id = %(id)s ORDER BY id",
                {"id": candidate_id},
            ).fetchall()
        return [dict(row["document"]) for row in rows]

    def gate_run(self, candidate_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT document FROM evolution.gate_run WHERE candidate_id = %(id)s ORDER BY created_at DESC, id DESC LIMIT 1",
                {"id": candidate_id},
            ).fetchone()
        return dict(row["document"]) if row else None

    # ---- 受控写面（离线入口） -------------------------------------------- #
    def _transition(self, candidate_id: str, to: str) -> dict[str, Any]:
        with self._connect() as connection:
            lock_evidence_txn(connection)
            row = connection.execute(
                "SELECT document FROM evolution.candidate WHERE candidate_id = %(id)s FOR UPDATE",
                {"id": candidate_id},
            ).fetchone()
            if row is None:
                raise InvalidEvidence(f"候选 {candidate_id} 不在账本内")
            document = dict(row["document"])
            current = str(document.get("status") or "proposed")
            if current != to:
                if not may_candidate_transition(current, to):
                    raise InvalidEvidence(f"候选状态机不允许 {current} → {to}")
                document["status"] = to
                connection.execute(
                    "UPDATE evolution.candidate SET document = %(document)s, status = %(status)s WHERE candidate_id = %(id)s",
                    {"document": json.dumps(document, ensure_ascii=False), "status": document["status"], "id": candidate_id},
                )
        return document

    def record_alignment(self, candidate_id: str, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        self._guard_writer()
        candidate = self._transition(candidate_id, "aligned")
        self._replace("evolution.alignment", "candidate_id", candidate_id, rows)
        return candidate

    def record_replay(
        self,
        candidate_id: str,
        *,
        alignments: Sequence[Mapping[str, Any]],
        actual: Mapping[str, Any],
    ) -> dict[str, Any]:
        self._guard_writer()
        with self._connect() as connection:
            lock_evidence_txn(connection)
            row = connection.execute(
                "SELECT document FROM evolution.candidate WHERE candidate_id = %(id)s FOR UPDATE",
                {"id": candidate_id},
            ).fetchone()
            if row is None:
                raise InvalidEvidence(f"候选 {candidate_id} 不在账本内")
            document = dict(row["document"])
            current = str(document.get("status") or "proposed")
            if current != "replayed":
                if not may_candidate_transition(current, "replayed"):
                    raise InvalidEvidence(f"候选状态机不允许 {current} → replayed")
                document["status"] = "replayed"
            document["actual"] = dict(actual)
            connection.execute(
                "UPDATE evolution.candidate SET document = %(document)s, status = %(status)s WHERE candidate_id = %(id)s",
                {"document": json.dumps(document, ensure_ascii=False), "status": document["status"], "id": candidate_id},
            )
        self._replace("evolution.alignment", "candidate_id", candidate_id, alignments)
        return document

    def record_gate_run(self, candidate_id: str, run: Mapping[str, Any]) -> dict[str, Any]:
        self._guard_writer()
        status = str(run.get("status") or "reject")
        candidate = self._transition(candidate_id, "gated" if status == "pass" else "rejected")
        row = {**dict(run), "candidate_id": candidate_id}
        with self._connect() as connection:
            lock_evidence_txn(connection)
            connection.execute(
                """
                INSERT INTO evolution.gate_run (id, candidate_id, status, document)
                VALUES (%(id)s, %(candidate_id)s, %(status)s, %(document)s)
                ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, document = EXCLUDED.document
                """,
                {
                    "id": str(run["id"]),
                    "candidate_id": candidate_id,
                    "status": status,
                    "document": json.dumps(row, ensure_ascii=False),
                },
            )
        return candidate

    def record_report(self, report: Mapping[str, Any]) -> None:
        self._guard_writer()
        row = dict(report)
        with self._connect() as connection:
            lock_evidence_txn(connection)
            connection.execute(
                """
                INSERT INTO evolution.report (report_id, candidate_id, side, set_key, document)
                VALUES (%(id)s, %(candidate_id)s, %(side)s, %(set_key)s, %(document)s)
                ON CONFLICT (report_id) DO UPDATE SET document = EXCLUDED.document
                """,
                {
                    "id": str(row["id"]),
                    "candidate_id": row.get("candidate_id"),
                    "side": str(row["side"]),
                    "set_key": str(row["set_key"]),
                    "document": json.dumps(row, ensure_ascii=False),
                },
            )

    def _replace(self, table: str, key: str, value: str, rows: Sequence[Mapping[str, Any]]) -> None:
        with self._connect() as connection:
            connection.execute(f"DELETE FROM {table} WHERE {key} = %(value)s", {"value": value})
            for row in rows:
                document = dict(row)
                connection.execute(
                    f"INSERT INTO {table} (id, candidate_id, document) VALUES (%(id)s, %(candidate_id)s, %(document)s)",
                    {
                        "id": str(document["id"]),
                        "candidate_id": document.get("candidate_id") or value,
                        "document": json.dumps(document, ensure_ascii=False),
                    },
                )


def make_ledger(settings: Settings, *, writer: bool = False) -> Any:
    """组合根：Compose 里读面用 demo_release 只读身份、写面用离线演化身份；否则回退内存种子。

    写侧 DSN 只有 ``evolution_database_url``（demo_evolution——0013 起对 ``evolution`` 有
    DML），且该凭据刻意不经 env 注入就拿不到（T06 三轮阻塞 2）：在线 API 的身份即使被
    要求跑离线写命令，也会在这里显式拒绝，而不是回退到 ``database_url``（demo_app 对证据
    账本只读，写会在数据库层直接 42501）。``release_database_url`` 只有 SELECT，Python 的
    writer 标志只是第二道锁。GEPA 池文档随镜像里的版本化种子进入两个适配器，前沿在读侧
    现算，账本不复制一份可能漂移的池。
    """
    pool: list[dict[str, Any]] = []
    seed: SeedDocument | None = None
    if settings.evolution_seed_file.exists():
        seed = load_evolution_seed(settings)
        pool = seed.pool
    if settings.store_backend == "postgres" and settings.release_database_url:
        if writer:
            if not settings.evolution_database_url:
                raise EvolutionLedgerUnavailable(
                    "离线演化写侧需要 ONTOLOGY_EVOLUTION_DATABASE_URL（demo_evolution）："
                    "运行/API 身份不持有证据写凭据，请在 evolution-writer 一次性服务里执行本命令。",
                )
            dsn = settings.evolution_database_url
        else:
            dsn = settings.release_database_url
        return PostgresEvolutionLedger(dsn, pool=pool, writer=writer)
    if seed is None:
        raise EvolutionLedgerUnavailable(f"演化种子文件缺失: {settings.evolution_seed_file}")
    return InMemoryEvolutionLedger.from_seed(seed, writer=writer)


__all__ = [
    "EvolutionLedgerUnavailable",
    "InMemoryEvolutionLedger",
    "PostgresEvolutionLedger",
    "SeedDocument",
    "load_evolution_seed",
    "make_ledger",
    "with_pareto",
]
