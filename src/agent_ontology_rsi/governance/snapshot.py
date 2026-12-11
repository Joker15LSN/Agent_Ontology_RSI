"""治理 L4 的版本化只读业务投影：把评估用业务数据锚定到声明的快照 ID 与内容。

D04 第三次补修的因果链：报告声明快照 ``D_iter2_20261211``，则 L4 的业务读数必须来自
一份**按 ID 与内容双向可追溯**的固定投影，而不是随时会被普通订单写入改动的在线
``app.demo_contract``。本模块提供三件事：

- :func:`build_projection`：纯函数，从版本化种子 ``demo-v1`` 确定性导出投影行与
  内容校验值（sha256），与数据库无关，可单测；
- :func:`materialize`：governance-bootstrap 以迁移身份把投影写进 ``governance.*``
  三张表（幂等：内容一致只核对不重写，不一致则整版替换）；
- :class:`GovernanceSnapshotData`：门控侧只读适配器，与 :class:`..store.PostgresStore`
  同一 duck 接口（``contract_metric``/``mandatory_constraint``），快照缺失、不可达或
  版本不匹配时抛 :class:`SnapshotUnavailable`，由 L4 评分转写成可理解的未通过诊断。

在线 Demo 的业务取数行为与盲测隔离边界不变：治理身份只获得这三张表的 SELECT。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

PROJECTION_GENERATOR = "gov-business-v1"


class SnapshotUnavailable(RuntimeError):
    """固定业务快照缺失 / 不可达 / 版本不匹配（携带面向报告的中文诊断）。"""


def _canonical_amount(value: Any) -> str:
    return f"{Decimal(str(value)):.2f}"


def canonical_sha256(
    contracts: list[list[Any]], constraints: list[list[Any]]
) -> str:
    """对已归一的投影行求内容校验值（行内顺序与库内回读一致）。"""
    canonical = json.dumps(
        {
            "generator": PROJECTION_GENERATOR,
            "contracts": [[row[0], row[1], int(row[2]), _canonical_amount(row[3]), row[4]] for row in contracts],
            "constraints": [[row[0], row[1], str(row[2] or ""), str(row[3] or "")] for row in constraints],
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_projection(seed_document: dict[str, Any]) -> dict[str, Any]:
    """从 demo 种子文档确定性导出投影行 + 内容校验值（纯函数，可单测）。"""
    contracts = sorted(
        [
            [
                str(row["contract_id"]),
                str(row["region"]),
                int(row["signed_year"]),
                _canonical_amount(row["amount_wan"]),
                str(row["caliber"]),
            ]
            for row in seed_document.get("contracts", [])
        ]
    )
    constraints = sorted(
        [
            [
                str(row["constraint_id"]),
                str(row["severity"]),
                str(row.get("mandatory_caliber") or ""),
                str(row.get("rule") or ""),
            ]
            for row in seed_document.get("constraints", [])
        ]
    )
    return {
        "source_version": str(seed_document.get("demo_version", "")),
        "contracts": contracts,
        "constraints": constraints,
        "content_sha256": canonical_sha256(contracts, constraints),
    }


def _connect(database_url: str):
    import psycopg

    return psycopg.connect(database_url, connect_timeout=5, autocommit=True)


def materialize(
    database_url: str,
    seed_document: dict[str, Any],
    *,
    snapshot_id: str,
    seed: int,
    generator_version: str = PROJECTION_GENERATOR,
) -> dict[str, Any]:
    """以迁移身份幂等物化投影；返回装载回执（含动作与内容校验值）。"""
    projection = build_projection(seed_document)
    try:
        with _connect(database_url) as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT content_sha256 FROM governance.business_snapshot WHERE snapshot_id = %s",
                (snapshot_id,),
            )
            head = cursor.fetchone()
            if head and head[0] == projection["content_sha256"]:
                # 登记头一致还不够：回读库内投影行重算，行被篡改时同样重建。
                cursor.execute(
                    "SELECT contract_id, region, signed_year, amount_wan, caliber"
                    " FROM governance.snap_contract WHERE snapshot_id = %s",
                    (snapshot_id,),
                )
                stored = sorted([row[0], row[1], int(row[2]), f"{row[3]:.2f}", row[4]] for row in cursor.fetchall())
                cursor.execute(
                    "SELECT constraint_id, severity, COALESCE(mandatory_caliber, ''), rule"
                    " FROM governance.snap_constraint WHERE snapshot_id = %s",
                    (snapshot_id,),
                )
                stored_constraints = sorted([list(row) for row in cursor.fetchall()])
                if (
                    stored == sorted(projection["contracts"])
                    and stored_constraints == sorted(projection["constraints"])
                    and canonical_sha256(stored, stored_constraints) == projection["content_sha256"]
                ):
                    return {
                        "snapshot_id": snapshot_id,
                        "action": "verified",
                        "content_sha256": projection["content_sha256"],
                        "contracts": len(stored),
                        "constraints": len(stored_constraints),
                    }
            cursor.execute(
                "DELETE FROM governance.business_snapshot WHERE snapshot_id = %s", (snapshot_id,)
            )
            cursor.execute(
                "INSERT INTO governance.business_snapshot (snapshot_id, generator_version, seed,"
                " content_sha256, source_version, note) VALUES (%s, %s, %s, %s, %s, %s)",
                (
                    snapshot_id, generator_version, seed, projection["content_sha256"],
                    projection["source_version"], "governance-bootstrap 从版本化种子确定性物化",
                ),
            )
            cursor.executemany(
                "INSERT INTO governance.snap_contract (snapshot_id, contract_id, region,"
                " signed_year, amount_wan, caliber) VALUES (%s, %s, %s, %s, %s, %s)",
                [[snapshot_id, *row] for row in projection["contracts"]],
            )
            cursor.executemany(
                "INSERT INTO governance.snap_constraint (snapshot_id, constraint_id, severity,"
                " mandatory_caliber, rule) VALUES (%s, %s, %s, NULLIF(%s, ''), %s)",
                [[snapshot_id, *row] for row in projection["constraints"]],
            )
    except Exception as error:
        if getattr(error, "sqlstate", "") == "42P01":
            raise SnapshotUnavailable(
                "治理业务投影表不存在：迁移 0007_iteration4_business_snapshot.sql 未执行"
            ) from error
        raise
    return {
        "snapshot_id": snapshot_id,
        "action": "refreshed" if head else "materialized",
        "content_sha256": projection["content_sha256"],
        "contracts": len(projection["contracts"]),
        "constraints": len(projection["constraints"]),
    }


@dataclass
class GovernanceSnapshotData:
    """门控侧只读适配器：与 PostgresStore 同 duck 接口，但只读固定投影。"""

    database_url: str
    snapshot_id: str
    _head: dict[str, Any] | None = field(default=None, init=False, repr=False)

    def head(self) -> dict[str, Any]:
        if self._head is None:
            self._head = self._read_head()
        return self._head

    def _read_head(self) -> dict[str, Any]:
        try:
            with _connect(self.database_url) as connection, connection.cursor() as cursor:
                cursor.execute(
                    "SELECT content_sha256, source_version FROM governance.business_snapshot"
                    " WHERE snapshot_id = %s",
                    (self.snapshot_id,),
                )
                row = cursor.fetchone()
                other = ""
                if row is None:
                    cursor.execute(
                        "SELECT snapshot_id FROM governance.business_snapshot LIMIT 1"
                    )
                    rival = cursor.fetchone()
                    other = str(rival[0]) if rival else ""
        except Exception as error:
            if getattr(error, "sqlstate", "") == "42P01":
                raise SnapshotUnavailable(
                    f"治理业务投影表不存在（迁移 0007 未执行），无法按快照 {self.snapshot_id} 取数"
                ) from error
            raise SnapshotUnavailable(
                f"治理业务快照 {self.snapshot_id} 不可达：{type(error).__name__}: {str(error)[:120]}"
            ) from error
        if row is None:
            if other:
                raise SnapshotUnavailable(
                    f"治理业务快照版本不匹配：报告声明 {self.snapshot_id}，库内只有 {other}；"
                    "需以当前种子重跑 governance-bootstrap"
                )
            raise SnapshotUnavailable(
                f"治理业务快照 {self.snapshot_id} 缺失：请先以迁移身份运行 governance-bootstrap"
                " 物化只读业务投影"
            )
        return {"content_sha256": row[0], "source_version": row[1]}

    @property
    def content_sha256(self) -> str:
        return str(self.head()["content_sha256"])

    def digest(self) -> str | None:
        """报告用内容锚点：不可用时返回 None，绝不把诊断路径变成评估器崩溃。"""
        try:
            return self.content_sha256
        except SnapshotUnavailable:
            return None

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        self.head()
        with _connect(self.database_url) as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT COALESCE(SUM(amount_wan), 0)::numeric(14, 2), count(*)"
                " FROM governance.snap_contract"
                " WHERE snapshot_id = %(snapshot_id)s AND region = %(region)s"
                "   AND signed_year = %(signed_year)s"
                "   AND (%(caliber)s = 'all' OR caliber = 'signed')",
                {
                    "snapshot_id": self.snapshot_id, "region": region,
                    "signed_year": int(signed_year), "caliber": caliber,
                },
            )
            row = cursor.fetchone()
        return {"amount_wan": f"{Decimal(str(row[0])):.2f}", "contract_count": int(row[1])}

    def mandatory_constraint(self) -> dict[str, Any]:
        self.head()
        with _connect(self.database_url) as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT constraint_id, mandatory_caliber, rule FROM governance.snap_constraint"
                " WHERE snapshot_id = %s AND severity = 'blocker' AND mandatory_caliber IS NOT NULL"
                " ORDER BY constraint_id LIMIT 1",
                (self.snapshot_id,),
            )
            row = cursor.fetchone()
        if row is None:
            raise SnapshotUnavailable(
                f"治理业务快照 {self.snapshot_id} 内没有生效口径约束行（投影不完整，重跑 governance-bootstrap）"
            )
        return {"constraint_id": row[0], "mandatory_caliber": row[1], "rule": row[2]}
