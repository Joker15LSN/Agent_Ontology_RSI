"""`verify_semantic_probe`：受控只读诊断，验证 Mapping 是否依然与真实数据一致。

深接口只有一个:func:`verify_semantic_probe`——输入"已登记映射 + 结构化过滤条件 +
授权范围"，输出字段枚举分布与非空率。隔离靠三重硬约束而不是约定：

1. **身份隔离**：探测走独立的 `demo_probe` 角色 DSN，该角色只有
   ``probe_sources`` schema 的 SELECT，没有任何本体/业务库写权限；
2. **语句隔离**：物理引用必须命中登记白名单（``probe-source://<key>``），
   列名与算子按白名单编译成参数化 SQL——任意 SQL 在本接口没有落点；
3. **资源隔离**：``LIMIT 20`` 与 ``statement_timeout = 3s`` 在同一事务内
   ``SET LOCAL``，读不到就返回错误，绝不拖垮宿主库。

产出同时服务"证据时效性"判定：把观测分布与证据登记时的 ``observed_sample``
对比，漂移即 stale（供 schema_drift 事件与 L2 事实评估消费）。
"""

from __future__ import annotations

import re
from typing import Any

from .contracts import InvalidPatch

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_OPERATORS = ("eq", "in", "is_null", "gte", "lte")
PROBE_LIMIT = 20
PROBE_TIMEOUT_MS = 3000


def registration_for(registry: list[dict[str, Any]], mapping_id: str) -> dict[str, Any]:
    """探测只对**已登记映射**开放：注册表是唯一入口，未登记即 422。

    这也是"禁止任意 SQL"的落点——物理表名不出现在请求里，引擎只按
    ``mapping_id`` 查 ``governance.probe_source`` 登记行；表名/列名/可过滤列
    全部来自服务端数据，而非调用方输入。
    """
    for row in registry:
        if row["mapping_id"] == mapping_id:
            return row
    raise InvalidPatch(f"映射 {mapping_id} 未在 probe_source 登记，禁止语义探测（不接受任意 SQL/表名）")


def _compile_filter(source: dict[str, Any], sample_filter: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
    """把结构化过滤编译为参数化 WHERE；任何越界键/算子都是契约错误（422 语义）。"""
    filterable = set(source["filterable_columns"])
    clauses: list[str] = []
    params: dict[str, Any] = {}
    for index, (column, condition) in enumerate(sorted((sample_filter or {}).items())):
        if not _IDENTIFIER.match(column) or column not in filterable:
            raise InvalidPatch(f"过滤列 {column!r} 不在映射 {source['source_key']} 的可过滤白名单内")
        if isinstance(condition, (str, int, float, bool)) or condition is None:
            condition = {"eq": condition}
        if not isinstance(condition, dict) or len(condition) != 1:
            raise InvalidPatch(f"过滤条件 {column} 必须是单一算子对象，如 {{\"eq\": ...}} 或 {{\"in\": [...]}}")
        operator, value = next(iter(condition.items()))
        if operator not in _OPERATORS:
            raise InvalidPatch(f"过滤算子 {operator!r} 非法，仅支持 {list(_OPERATORS)}")
        placeholder = f"f{index}"
        if operator == "is_null":
            clauses.append(f"{column} {'IS NULL' if value else 'IS NOT NULL'}")
        elif operator == "in":
            if not isinstance(value, list) or not value or len(value) > PROBE_LIMIT:
                raise InvalidPatch(f"{column} 的 in 需要 1–{PROBE_LIMIT} 个值的列表")
            clauses.append(f"{column} = ANY(%({placeholder})s)")
            params[placeholder] = list(value)
        else:
            clauses.append(f"{column} {'=' if operator == 'eq' else '>=' if operator == 'gte' else '<='} %({placeholder})s")
            params[placeholder] = value
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return where, params


def _distribution(rows: list[dict[str, Any]], columns: list[str]) -> tuple[dict[str, dict[str, int]], dict[str, float]]:
    distributions: dict[str, dict[str, int]] = {}
    non_null: dict[str, float] = {}
    total = len(rows) or 1
    for column in columns:
        counts: dict[str, int] = {}
        present = 0
        for row in rows:
            value = row.get(column)
            if value is None:
                continue
            present += 1
            key = value.isoformat() if hasattr(value, "isoformat") else str(value)
            counts[key] = counts.get(key, 0) + 1
        distributions[column] = dict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))
        non_null[column] = round(present / total, 4)
    return distributions, non_null


def verify_semantic_probe(
    database_url: str,
    source: dict[str, Any],
    *,
    sample_filter: dict[str, Any] | None = None,
    tenant_id: str,
    limit: int = PROBE_LIMIT,
    timeout_ms: int = PROBE_TIMEOUT_MS,
) -> dict[str, Any]:
    """执行只读探测查询，返回枚举分布/非空率/样例行。

    ``source`` 来自 ``governance.probe_source`` 登记表（列白名单唯一事实源）；
    调用方（引擎/CLI）先经 ``mapping.physical_ref`` 解析出 source_key 再取登记行，
    未登记映射在这里就会被拒绝——不存在"先执行再校验"的路径。
    """
    if source.get("tenant_id") != tenant_id:
        raise InvalidPatch("探测请求的租户与映射登记租户不一致")
    if not isinstance(limit, int) or not 1 <= limit <= PROBE_LIMIT:
        raise InvalidPatch(f"探测样本上限必须在 1–{PROBE_LIMIT} 行之间")
    where, params = _compile_filter(source, sample_filter)
    columns = [c["name"] for c in source["columns"]]
    for column in columns:
        if not _IDENTIFIER.match(column):
            raise InvalidPatch(f"登记列名非法：{column!r}")
    select_list = ", ".join(columns)
    sql = f"SELECT {select_list} FROM probe_sources.{source['table_name']}{where} LIMIT %(__limit__)s"
    params["__limit__"] = limit

    import psycopg  # 延迟导入：HTTP 面无需探测依赖

    with psycopg.connect(database_url, autocommit=False) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{int(timeout_ms)}ms",))
            try:
                cursor.execute(sql, params)
            except psycopg.errors.QueryCanceled as error:
                raise InvalidPatch(f"探测超过 {timeout_ms}ms 时限，已中断（证据视为不可复核）") from error
            rows = [dict(zip(columns, record)) for record in cursor.fetchall()]
        connection.rollback()  # 只读诊断，事务一律回滚，不留下任何会话状态

    distributions, non_null = _distribution(rows, columns)
    return {
        "source_key": source["source_key"],
        "executed_via": "demo_probe",
        "row_count": len(rows),
        "truncated": len(rows) >= limit,
        "columns": columns,
        "distributions": distributions,
        "non_null_rate": non_null,
        "samples": [
            {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
            for row in rows[:5]
        ],
    }


def revalidate_evidence(
    evidence: dict[str, Any],
    probe_result: dict[str, Any],
    *,
    ttl_days: int | None = None,
    now: Any = None,
) -> dict[str, Any]:
    """把探测实况与证据登记时的期望样本对比，给出 stale/ok 判定与差异清单。"""
    expected = evidence.get("observed_sample") or {}
    diffs: list[dict[str, Any]] = []
    for column, raw_spec in sorted(expected.items()):
        # 本体种子的历史登记把枚举写成裸列表（{"contract_status": ["SIGNED", …]}），
        # 新登记的规范形态是 {"enum": […]}；这里归一，两种形态都参与时效判定。
        spec = {"enum": raw_spec} if isinstance(raw_spec, list) else raw_spec
        observed_values = set((probe_result.get("distributions") or {}).get(column, {}))
        if isinstance(spec, dict) and "enum" in spec:
            declared = set(spec["enum"])
            unexpected = sorted(observed_values - declared)
            missing = sorted(declared - observed_values)
            if unexpected or missing:
                diffs.append({
                    "column": column,
                    "kind": "enum_drift",
                    "unexpected_values": unexpected,
                    "missing_values": missing,
                })
        if isinstance(spec, dict) and "min_non_null" in spec:
            rate = (probe_result.get("non_null_rate") or {}).get(column, 0.0)
            if rate < float(spec["min_non_null"]):
                diffs.append({"column": column, "kind": "null_rate_drift", "observed": rate, "floor": spec["min_non_null"]})
    stale_reasons = [f"数据漂移：{d['column']} {d['kind']}" for d in diffs]
    if ttl_days is not None and now is not None and evidence.get("verified_at") is not None:
        age_days = (now - evidence["verified_at"]).days
        if age_days > ttl_days:
            stale_reasons.append(f"证据已超过 TTL {age_days}d>{ttl_days}d")
    return {
        "evidence_id": evidence.get("evidence_id", ""),
        "stale": bool(diffs or stale_reasons),
        "diffs": diffs,
        "reasons": stale_reasons,
        "checked_columns": probe_result.get("columns", []),
    }
