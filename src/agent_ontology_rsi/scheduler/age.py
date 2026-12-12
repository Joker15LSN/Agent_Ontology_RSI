"""复杂多跳负载阈值判定与 Apache AGE 评估报告（§6.2 P3，可执行、可复算）。

规格要求"按需在同 PG 实例启用 Apache AGE 处理复杂多跳分析"——**按需**意味着先有证据再决定，
而不是先把 AGE 镜像塞进 Compose。本模块因此把评估做成三件实测：

1. **图规模与多跳负载**：从版本化种子取四域本体图规模（术语节点 / 映射边），跳数分布取
   :mod:`.eval_assets` 生成的 1024 题实测（≥4 跳才算复杂多跳负载，阈值 :data:`AGE_THRESHOLD_HOPS`）；
2. **实测 PostgreSQL 递归 CTE 延迟**：在同一 PG 实例的**会话级临时表**上重放合成多跳查询
   （``WITH RECURSIVE`` + 深度上限），按时序取 p50/p95——只读临时表，不建业务表、不装扩展；
3. **AGE 可用性探针**：查 ``pg_available_extensions`` 是否已有 ``age``，据此给出
   ``enable_age`` / ``defer_age`` / ``keep_recursive_cte`` 结论与下一步动作。

无 PostgreSQL 时（单测 / selfcheck）走**同图同查询形状**的进程内递归遍历，并如实标注
``measured.method``——决策口径一致，只是延迟数字来自内存遍历而非 PG。评估报告由离线引导链
（``scheduler-bootstrap`` / ``scheduler-tick``）写入 ``scheduler.setting``，HTTP 概览只读这份
持久化结果：页面请求不会每次现场跑一轮基准。
"""

from __future__ import annotations

import hashlib
import random
import time
from typing import Any, Mapping, Sequence

from .contracts import AGE_THRESHOLD_HOPS, BUSINESS_DOMAINS

# p95 延迟预算（ms）：递归 CTE 超过它，且跳数达到阈值，才支持启用 AGE。
DEFAULT_CTE_BUDGET_P95_MS = 1500
# 桥接表覆盖率下限：低于它说明多跳要靠大量桥接表拼装，递归 CTE 会显著劣化。
DEFAULT_BRIDGE_COVERAGE_MIN = 0.95
# 复杂多跳负载占比下限：≥4 跳题量占题库不足该比例时，不值得为图插件改变运行形态。
DEFAULT_MULTI_HOP_SHARE_MIN = 0.25
MEASURE_SAMPLES = 9
REPOS = ("term:finance", "term:org", "term:headcount", "term:marketing", "term:asset", "term:customer")


def _stable_index(text: str) -> int:
    """跨进程稳定的散列（不用内置 hash()，其字符串散列随 PYTHONHASHSEED 变化，会破坏可复算性）。"""
    return int(hashlib.sha256(text.encode()).hexdigest()[:8], 16)


def build_graph(term_nodes: int, mapping_edges: int, probes: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """确定性合成图：先为每个探针铺一条**恰好 required_hops 长**的可达路径，再随机补边到目标规模。

    路径先铺是必需的——否则"实测能否在阈值跳数内到达 target"会随边分布漂移，判定不可复算。
    """
    rng = random.Random(f"age-graph:{term_nodes}:{mapping_edges}")
    names = [
        f"{REPOS[index % len(REPOS)]}:{BUSINESS_DOMAINS[index % len(BUSINESS_DOMAINS)]}:{index:04d}"
        for index in range(term_nodes)
    ]
    edges: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def add(src: str, dst: str) -> None:
        if src != dst and (src, dst) not in seen:
            seen.add((src, dst))
            edges.append((src, dst))

    paths: dict[str, list[str]] = {}
    for probe in probes:
        root = str(probe["root"])
        hops = int(probe["required_hops"])
        chain = [root]
        for step in range(hops):
            chain.append(names[(_stable_index(root) + step * 37) % len(names)])
        chain[-1] = str(probe.get("target") or chain[-1])
        for src, dst in zip(chain, chain[1:]):
            add(src, dst)
        paths[root] = chain
    # 补齐到声明规模：随机有向边，允许形成富余路径（真实图远比最小路径稠密）。
    attempts = 0
    while len(edges) < mapping_edges and attempts < mapping_edges * 40:
        attempts += 1
        add(rng.choice(names), rng.choice(names))
    return {
        "term_nodes": len(names),
        "mapping_edges": len(edges),
        "edges": edges,
        "probe_paths": paths,
        "node_sample": names[:6],
    }


def adjacency(edges: Sequence[tuple[str, str]]) -> dict[str, list[str]]:
    graph: dict[str, list[str]] = {}
    for src, dst in edges:
        graph.setdefault(src, []).append(dst)
    return graph


def reachable_within(
    edges: Sequence[tuple[str, str]], root: str, target: str, *, max_depth: int
) -> tuple[bool, int]:
    """跳数上限内能否从 root 到 target（返回 (是否到达, 实际跳数)）——阈值判定的可复算依据。"""
    graph = adjacency(edges)
    if root == target:
        return True, 0
    frontier = {root}
    visited = {root}
    for depth in range(1, max_depth + 1):
        nxt: set[str] = set()
        for node in frontier:
            nxt.update(graph.get(node, ()))
        if target in nxt:
            return True, depth
        nxt -= visited
        visited |= nxt
        frontier = nxt
        if not frontier:
            break
    return False, 0


def traverse(edges: Sequence[tuple[str, str]], root: str, *, max_depth: int) -> dict[int, int]:
    """进程内递归遍历（与递归 CTE 同形状）：返回 {depth: 累计访问节点数}，用于无 PG 时的兜底度量。"""
    graph = adjacency(edges)
    frontier = {root}
    visited = {root}
    reached: dict[int, int] = {0: 1}
    for depth in range(1, max_depth + 1):
        nxt: set[str] = set()
        for node in frontier:
            nxt.update(graph.get(node, ()))
        nxt -= visited
        visited |= nxt
        reached[depth] = len(visited)
        frontier = nxt
        if not frontier:
            break
    return reached


def percentile(values: Sequence[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(ratio * (len(ordered) - 1)))))
    return ordered[index]


def measure_in_process(graph: Mapping[str, Any], probes: Sequence[Mapping[str, Any]], *, max_hops: int) -> dict[str, Any]:
    timings: dict[str, list[float]] = {}
    reached: dict[str, bool] = {}
    hops_used: dict[str, int] = {}
    for probe in probes:
        root = str(probe["root"])
        target = str(probe.get("target") or "")
        samples: list[float] = []
        for _ in range(MEASURE_SAMPLES):
            started = time.perf_counter()
            traverse(graph["edges"], root, max_depth=max_hops)
            samples.append((time.perf_counter() - started) * 1000.0)
        timings[root] = samples
        hit, depth = reachable_within(graph["edges"], root, target, max_depth=max_hops)
        reached[root] = hit
        hops_used[root] = depth
    per_depth = {
        root: {"p50_ms": round(percentile(values, 0.50), 4), "p95_ms": round(percentile(values, 0.95), 4)}
        for root, values in timings.items()
    }
    flat = [value for values in timings.values() for value in values]
    return {
        "method": "in-process-recursive-traversal",
        "note": "未连接 PostgreSQL：同图、同递归形状（深度上限 = 阈值跳数）在进程内复算，延迟非 PG 实测值。",
        "samples": len(flat),
        "p50_ms": round(percentile(flat, 0.50), 4),
        "p95_ms": round(percentile(flat, 0.95), 4),
        "per_probe_ms": per_depth,
        "reached": reached,
        "hops_used": hops_used,
    }


def measure_postgres(database_url: str, graph: Mapping[str, Any], probes: Sequence[Mapping[str, Any]], *, max_hops: int) -> dict[str, Any]:
    """在同 PG 实例的会话临时表上实测 ``WITH RECURSIVE`` 多跳延迟（只读、不建业务表、不装扩展）。"""
    import psycopg
    from psycopg.rows import dict_row

    sql = """
    WITH RECURSIVE walk(node, depth) AS (
        SELECT %(root)s::text, 0
      UNION ALL
        SELECT edge.dst, walk.depth + 1
          FROM pg_temp.d8_edge AS edge
          JOIN walk ON walk.node = edge.src
         WHERE walk.depth < %(max_depth)s
    )
    SELECT max(depth) AS depth, count(*) AS visits, bool_or(node = %(target)s) AS hit FROM walk
    """
    timings: dict[str, list[float]] = {}
    reached: dict[str, bool] = {}
    hops_used: dict[str, int] = {}
    with psycopg.connect(database_url, connect_timeout=5, row_factory=dict_row) as connection:
        available = connection.execute(
            "SELECT 1 AS hit FROM pg_available_extensions WHERE name = 'age'"
        ).fetchone()
        with connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE IF NOT EXISTS d8_edge (src text, dst text)")
            cursor.execute("TRUNCATE d8_edge")
            with cursor.copy("COPY d8_edge (src, dst) FROM STDIN") as sink:
                for src, dst in graph["edges"]:
                    sink.write_row((src, dst))
            cursor.execute("CREATE INDEX ON d8_edge (src)")
            for probe in probes:
                root = str(probe["root"])
                target = str(probe.get("target") or "")
                samples: list[float] = []
                row: dict[str, Any] | None = None
                for _ in range(MEASURE_SAMPLES):
                    started = time.perf_counter()
                    row = cursor.execute(
                        sql, {"root": root, "target": target, "max_depth": max_hops}
                    ).fetchone()
                    samples.append((time.perf_counter() - started) * 1000.0)
                timings[root] = samples
                reached[root] = bool((row or {}).get("hit"))
                hops_used[root] = int((row or {}).get("depth") or 0)
    per_depth = {
        root: {"p50_ms": round(percentile(values, 0.50), 3), "p95_ms": round(percentile(values, 0.95), 3)}
        for root, values in timings.items()
    }
    flat = [value for values in timings.values() for value in values]
    return {
        "method": "postgres-recursive-cte",
        "note": "同 PG 实例会话临时表上的 WITH RECURSIVE 实测（合成图，不含业务数据）。",
        "samples": len(flat),
        "p50_ms": round(percentile(flat, 0.50), 3),
        "p95_ms": round(percentile(flat, 0.95), 3),
        "per_probe_ms": per_depth,
        "reached": reached,
        "hops_used": hops_used,
        "age_extension_available": bool(available),
    }


def decide(
    *,
    max_hops: int,
    threshold: int,
    multi_hop: int,
    total_questions: int,
    p95_ms: float,
    budget_ms: int,
    bridge_coverage: float,
) -> tuple[str, list[str]]:
    """阈值判定（可注入实测值复算三档结论）：启用 / 暂缓 / 维持递归 CTE。

    判定式只有这一处：报告、CLI 与单测共用它，因此页面结论永远能被同一组数字推出来。
    """
    reasons: list[str] = []
    share = (multi_hop / total_questions) if total_questions else 0.0
    over_hops = max_hops >= threshold
    heavy_load = share >= DEFAULT_MULTI_HOP_SHARE_MIN
    over_budget = p95_ms > budget_ms
    thin_bridge = bridge_coverage < DEFAULT_BRIDGE_COVERAGE_MIN
    reasons.append(
        f"最长跳数 {max_hops} {'≥' if over_hops else '<'} 阈值 {threshold}"
        f"（≥{threshold} 跳负载 {multi_hop}/{total_questions} = {share * 100:.1f}%，"
        f"占比下限 {DEFAULT_MULTI_HOP_SHARE_MIN * 100:.0f}%）"
    )
    reasons.append(f"递归 CTE p95 {p95_ms}ms {'>' if over_budget else '≤'} 预算 {budget_ms}ms")
    reasons.append(f"桥接表覆盖率 {bridge_coverage:.3f} {'<' if thin_bridge else '≥'} 下限 {DEFAULT_BRIDGE_COVERAGE_MIN}")
    if not over_hops:
        return "keep_recursive_cte", reasons + ["跳数未达阈值：递归 CTE 足以承载，不引入图插件"]
    if not heavy_load:
        return "keep_recursive_cte", reasons + ["复杂多跳负载占比不足：为少数查询改变运行形态不划算"]
    if over_budget or thin_bridge:
        return "enable_age", reasons + [
            "跳数阈值与负载占比同时达成，且" + ("P95 延迟超预算" if over_budget else "桥接覆盖不足")
            + "：按需在同 PG 实例启用 AGE 扩展（不预拉外网镜像，先灰度单域）"
        ]
    return "defer_age", reasons + [
        "阈值与负载达成但递归 CTE 仍在预算内：保留 CTE，建立多跳延迟看板，"
        "p95 越过预算或桥接覆盖跌破下限即翻转为 enable_age"
    ]


def evaluate(seed: Mapping[str, Any], *, database_url: str = "", bank_hops: Mapping[str, int] | None = None) -> dict[str, Any]:
    """产出可直接渲染的 AGE 评估报告（决策 + 依据 + 实测数字，全部可复算）。"""
    declared = dict(seed.get("age_evaluation") or {})
    graph_meta = dict(declared.get("graph") or {})
    probes = [dict(probe) for probe in declared.get("probe_roots") or []]
    threshold = int(declared.get("threshold_hops") or AGE_THRESHOLD_HOPS)
    rules = dict(declared.get("decision_rules") or {})
    budget = int(declared.get("cte_budget_p95_ms") or DEFAULT_CTE_BUDGET_P95_MS)

    term_nodes = int(graph_meta.get("term_nodes") or 0)
    mapping_edges = int(graph_meta.get("mapping_edges") or 0)
    graph = build_graph(term_nodes, mapping_edges, probes)
    bank = dict(bank_hops or {})
    total_questions = sum(int(count) for count in bank.values())
    probe_hops = [int(probe["required_hops"]) for probe in probes]
    max_hops = max(probe_hops + [int(key) for key in bank] or [0])
    multi_hop = sum(count for hop, count in bank.items() if int(hop) >= threshold)

    measured: dict[str, Any]
    if database_url:
        try:
            measured = measure_postgres(database_url, graph, probes, max_hops=max(max_hops, threshold))
        except Exception as error:  # 数据库不可用时明确降级，而不是让概览 500
            measured = measure_in_process(graph, probes, max_hops=max(max_hops, threshold))
            measured["fallback_reason"] = f"PG 实测失败，退回进程内复算: {type(error).__name__}: {error}"
    else:
        measured = measure_in_process(graph, probes, max_hops=max(max_hops, threshold))

    p95 = float(measured.get("p95_ms") or 0.0)
    coverage = float(graph_meta.get("bridge_coverage") or DEFAULT_BRIDGE_COVERAGE_MIN)
    decision, reasons = decide(
        max_hops=max_hops,
        threshold=threshold,
        multi_hop=multi_hop,
        total_questions=total_questions,
        p95_ms=p95,
        budget_ms=budget,
        bridge_coverage=coverage,
    )
    return {
        "decision": decision,
        "enable_recommended": decision == "enable_age",
        "stage": "P3 按需评估（§6.2）",
        "threshold_hops": threshold,
        "max_hops_required": max_hops,
        "multi_hop_questions": multi_hop,
        "multi_hop_share": round(multi_hop / total_questions, 4) if total_questions else 0.0,
        "total_questions": total_questions,
        "hop_distribution": {str(hop): int(count) for hop, count in sorted(bank.items(), key=lambda item: int(item[0]))},
        "graph": {
            "term_nodes": graph["term_nodes"],
            "mapping_edges": graph["mapping_edges"],
            "domains": int(graph_meta.get("domains") or 4),
            "bridge_coverage": coverage,
            "note": str(graph_meta.get("note") or ""),
            "node_sample": graph["node_sample"],
        },
        "measured": measured,
        "cte_budget_p95_ms": budget,
        "age_extension_available": bool(measured.get("age_extension_available")),
        "reasons": reasons,
        "action": str(rules.get("stage") or "按需在同 PG 实例启用 AGE 扩展，不预拉外网镜像"),
        "enable_when": str(rules.get("enable_when") or ""),
        "keep_when": str(rules.get("keep_when") or ""),
        "probes": [
            {
                "root": str(probe["root"]),
                "target": str(probe.get("target") or ""),
                "required_hops": int(probe["required_hops"]),
                "reached_within_threshold": bool(measured.get("reached", {}).get(str(probe["root"]))),
                "hops_used": (measured.get("hops_used") or {}).get(str(probe["root"])),
                "p95_ms": (measured.get("per_probe_ms") or {}).get(str(probe["root"]), {}).get("p95_ms"),
            }
            for probe in probes
        ],
    }


__all__ = [
    "DEFAULT_BRIDGE_COVERAGE_MIN",
    "DEFAULT_CTE_BUDGET_P95_MS",
    "DEFAULT_MULTI_HOP_SHARE_MIN",
    "MEASURE_SAMPLES",
    "REPOS",
    "build_graph",
    "decide",
    "evaluate",
    "measure_in_process",
    "measure_postgres",
    "percentile",
    "reachable_within",
    "traverse",
]
