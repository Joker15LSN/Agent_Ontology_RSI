"""§4.2 七层诊断树 + §4.4 Oracle 探针：从**已发生的轨迹**推根因，而不是从标签读根因。

分类只读三类客观信号，且严格按 §4.2 的因果先后顺序（R1 → R7）打点：

1. 事件与载荷：``ontology.browse`` 的 ``returned_ids`` 与 ``retrieval_policy.returned_before_trim``、
   ``ontology.rule_applied`` 的 ``constraint_id/applied``、``agent.plan_created`` 的 ``task_count``、
   终态（放行 / 预期拦截 / 意外失败）；
2. 判分失败项：由 :func:`matrix.judge_question` 用**未覆盖的**账本重算的权威读数判出；
3. 案例登记的期望层（盲测标签）：只用于算**归因准确率**，不参与分类本身——
   所以准确率是可判分的实测值，不是把答案抄进推理过程的自证。标签可按格声明
   （``{"A": "R2", "*": "R3"}``），因为一格注入的缺陷本就是另一个缺陷。

允许多标签（一条失败样本可同时命中 R2 与 R4），首偏离按因果顺序取**最早**一层。
Oracle 探针在隔离的离线视图上重跑同一批 ``(question, seed)``（含同一批预置故障，
否则探针是在跟被削弱过的题面比）：一次恢复只说明该环节是**充分改善点**
（``sufficient_improvement``），不足以断言唯一根因（``sole_cause`` 恒为 False）。
``confirmed`` 需要「最早层 = 干预层 + 该探针翻转了被判到这一层的样本 + ≥2 个种子恢复
+ 没有别的层能解释同一批样本」，缺一律降级。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ..contracts import SemanticEventName
from .contracts import (
    ATTRIBUTION_MIN_ACCURACY,
    CELLS,
    CONFIRM_MIN_RECOVERY_SEEDS,
    ORACLE_BY_ID,
    RCA_LAYER_BY_ID,
    RCA_LAYERS,
    RCA_LAYER_IDS,
    InterventionRecord,
    InvalidMatrix,
)
from .matrix import (
    CellSide,
    apply_data_fault,
    apply_input_patch,
    cell_setup,
    harness_for,
    judge_question,
    run_once,
)
from .oracle import apply_intervention

# §4.2 的因果顺序：越靠前越上游，多标签时首偏离取最小序。
_LAYER_ORDER = {str(row["id"]): int(row["order"]) for row in RCA_LAYERS}


def _payloads(side: CellSide, name: str) -> list[dict[str, Any]]:
    return side.payloads(str(name))


def declared_layer(question: Mapping[str, Any], cell: str) -> str:
    """案例登记的期望层：可以是单层，也可以按格登记（缺格用 ``*`` 兜底）。"""
    raw = question.get("expected_layer")
    if isinstance(raw, Mapping):
        return str(raw.get(cell) or raw.get("*") or "")
    return str(raw or "")


def classify_sample(
    side: CellSide,
    judged: Mapping[str, Any],
    *,
    question: Mapping[str, Any],
    authority: Mapping[str, Any],
) -> list[str]:
    """一条失败样本的根因标签集合（因果顺序排列）；判分通过的样本不归因。"""
    if judged.get("passed"):
        return []
    failed = {str(item) for item in judged.get("failed") or []}
    layers: list[str] = []

    browse = _payloads(side, SemanticEventName.ONTOLOGY_BROWSE)
    resolve = _payloads(side, SemanticEventName.ONTOLOGY_RESOLVE)
    rules = _payloads(side, SemanticEventName.ONTOLOGY_RULE_APPLIED)
    plans = _payloads(side, SemanticEventName.PLAN_CREATED)
    violations = _payloads(side, SemanticEventName.RULE_VIOLATION)
    governed = bool(question.get("governed_metric"))

    # R1 知识空白：权威口径本身就取不到事实行——换模型/换框架都救不回来，属数据治理。
    # 只有"确实读过且读到 0 行"才算空白；没有真值声明（读数为空串）不构成 R1。
    blank = str(judged.get("fact_rows") or "")
    if "knowledge-gap" in failed or (question.get("truth") and blank == "0"):
        layers.append("R1")

    # R2 本体缺陷：本次运行引用的强制约束与该题受治理指标的权威约束不同，或受治理指标没留下规则判定。
    # 权威约束按题取（一道题只受一个域的口径约束），案例级 authority 只作兜底。
    expected_rule = str(question.get("authoritative_constraint") or authority.get("constraint_id") or "")
    cited_rules = {str(payload.get("constraint_id") or "") for payload in rules + violations} - {""}
    wrong_rule_cited = bool(expected_rule) and bool(cited_rules) and expected_rule not in cited_rules
    drifted = any(item.startswith("drift_excluded") for item in failed)
    if "cite_constraint" in failed and (wrong_rule_cited or not cited_rules):
        layers.append("R2")
    elif wrong_rule_cited:
        layers.append("R2")
    elif not rules and governed:
        layers.append("R2")

    # R3 检索缺陷：概念已在（升级后的）本体里登记，但没进本次召回，或被检索预算裁掉。
    recalled_ids = {
        str(item)
        for payload in browse + resolve
        for item in (payload.get("returned_ids") or payload.get("concept_ids") or payload.get("mappings") or [])
    }
    wanted = str((question.get("oracle") or {}).get("require_recalled") or "")
    trimmed = any(
        int(((payload.get("retrieval_policy") or {}).get("returned_before_trim")) or 0) > len(payload.get("returned_ids") or [])
        for payload in browse
    )
    if "recalled" in failed:
        layers.append("R3")
    elif wanted and wanted not in recalled_ids and (trimmed or not browse):
        layers.append("R3")

    # R4 上下文缺陷：口径规则已在轨迹里判定，答复却仍用漂移读数作答，或干脆没带出口径依据。
    if "cite_constraint" in failed and "R2" not in layers:
        layers.append("R4")
    elif drifted and rules:
        layers.append("R4")

    # R5 规划/团队/核验缺陷：计划缺失或维度不足；上游语义层都没缺陷却以拦截/异常收口
    # ——门控自身过严，或候选核验语义与本体升级相互抵消（§4.3 的 Δ_OH 负向来源）。
    required_tasks = int((question.get("plan") or {}).get("min_tasks") or 0)
    task_count = max((int(payload.get("task_count") or 0) for payload in plans), default=0)
    if "plan" in failed or (governed and not plans) or (required_tasks and 0 < task_count < required_tasks):
        layers.append("R5")
    elif side.observed in {"blocked", "failed"} and not ({"R1", "R2", "R3", "R4"} & set(layers)):
        layers.append("R5")

    # R6 工具/数据平台故障：查询遵循了强制口径、核验也放行，读数却与冻结快照重算不符。
    # 这是"运行自述正常"的静默数据错误；被核验拦下（blocked/failed）的属 R5，不混在这里。
    numbers_off = any(item.startswith("authoritative:") for item in failed)
    rule_said_ok = any(payload.get("applied") is True for payload in rules)
    if governed and numbers_off and rule_said_ok and side.observed == "verified" and not ({"cite_constraint", "recalled"} & failed) and not drifted:
        layers.append("R6")

    # R7 模型上限/意图歧义：上游六层都没有可观测缺陷，答复仍然偏离。
    if not layers:
        layers.append("R7")
    return sorted(set(layers), key=lambda layer: _LAYER_ORDER[layer])


def _event_index(side: CellSide, *prefixes: str) -> int | None:
    """按事件名前缀找第一个命中的步点（事件名是封闭枚举，前缀只用于同族事件）。"""
    for index, event in enumerate(side.events):
        name = str(event.get("name") or "")
        if any(name.startswith(prefix) for prefix in prefixes):
            return index
    return None


def first_deviation(side: CellSide, layers: Sequence[str]) -> dict[str, Any]:
    """首偏离留痕：层 + 轨迹 + 事件序号，验收可顺着 trace 回到具体步点。

    这里**不记盲测期望层**：逐条 ``declared``/``agrees`` 会把每题的标准答案随接口投影出去，
    而盲测面只允许公开聚合值（``diagnose_cells`` 的 ``attribution_accuracy``）。
    """
    primary = str(layers[0]) if layers else ""
    index = {
        "R1": _event_index(side, "harness.answer"),
        "R2": _event_index(side, "ontology.rule_applied"),
        "R3": _event_index(side, "ontology.browse"),
        "R4": _event_index(side, "ontology.rule_applied", "harness.answer"),
        "R5": _event_index(side, "agent.plan", "harness.answer"),
        "R6": _event_index(side, "ontology.rule_applied"),
        "R7": None,
    }.get(primary)
    if index is None and side.events:
        # 该层没有专属事件（R1/R7 或事件序列不齐）时钉在末事件：仍可从 trace 复看到失败答复本身。
        index = len(side.events) - 1
    row: dict[str, Any] = {
        "question_id": side.question_id,
        "seed": side.seed,
        "cell": side.cell,
        "layer": primary,
        "trace_id": side.trace_id,
        "event_index": index,
        "layers": list(layers),
    }
    return row


def diagnose_cells(
    case: Mapping[str, Any],
    evidence: Mapping[str, Any],
    *,
    authority: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """四格证据 → §4.2 的多标签分布、首偏离与归因准确率（附带未投影的样本标签，供置信度用）。"""
    by_id = {str(row["id"]): row for row in case.get("questions") or []}
    sides = dict(evidence.get("sides") or {})
    tags: dict[str, list[str]] = {}
    deviations: list[dict[str, Any]] = []
    agreements: list[bool] = []
    failing = 0

    for cell in CELLS:
        for row in evidence["items"][cell]:
            key = f"{cell}:{row['question_id']}:{int(row['seed'])}"
            side = sides.get((cell, str(row["question_id"]), int(row["seed"])))
            if side is None:
                continue
            question = by_id.get(str(row["question_id"])) or {}
            judged = {
                "passed": bool(row.get("passed")),
                "failed": list(row.get("failed_checks") or []),
                "fact_rows": str(row.get("fact_rows") or ""),
            }
            layers = classify_sample(side, judged, question=question, authority=authority)
            tags[key] = layers
            if not layers:
                continue
            failing += 1
            deviations.append(first_deviation(side, layers))
            # 期望层只在本地参与聚合计数：它一旦进了留痕行就随接口出网（盲测标签泄漏）。
            declared = declared_layer(question, cell)
            if declared:
                agreements.append(layers[0] == declared)

    layers_out: list[dict[str, Any]] = []
    for layer in RCA_LAYER_IDS:
        hits = [key for key, values in tags.items() if layer in values]
        weight = round(len(hits) / failing, 4) if failing else 0.0
        meta = RCA_LAYER_BY_ID[layer]
        layers_out.append(
            {
                "layer": layer,
                "label": str(meta["label"]),
                "question": str(meta["question"]),
                "route": str(meta["route"]),
                "weight": weight,
                "samples": sorted({key.split(":")[1] for key in hits})[:8],
            },
        )
    counted = [row for row in deviations if row.get("layer")]
    primary_counts: dict[str, int] = {}
    for row in counted:
        primary_counts[row["layer"]] = primary_counts.get(row["layer"], 0) + 1
    primary_layer = max(primary_counts, key=lambda key: (primary_counts[key], -_LAYER_ORDER[key])) if primary_counts else ""
    accuracy = round(sum(1 for ok in agreements if ok) / len(agreements), 4) if agreements else None
    classified = len(tags)
    block = {
        "primary_layer": primary_layer,
        "confidence": "insufficient",  # 由 attach_confidence 结合 Oracle 探针升级
        "layers": layers_out,
        "samples": failing,
        "confirmed": 0,
        "attribution_accuracy": accuracy,
        "first_deviations": counted[:12],
        "start_version": dict(evidence.get("start_version") or {}),
        "notes": [
            f"七层归因基于 {classified} 条已判分样本的实况轨迹（多标签，首偏离按因果顺序取最早一层）",
            *(
                [
                    f"单点归因准确率 {accuracy:.2%}（仅在有独立可判分标签的 {len(agreements)} 条样本上统计），"
                    f"{'达到' if accuracy >= ATTRIBUTION_MIN_ACCURACY else '未达'}验收下限 {ATTRIBUTION_MIN_ACCURACY:.0%}"
                ]
                if accuracy is not None
                else ["案例未登记盲测期望层，归因准确率不出数"]
            ),
        ],
    }
    return block, tags


async def run_oracle_probes(
    settings: Any,
    case: Mapping[str, Any],
    evidence: Mapping[str, Any],
    *,
    store: Any,
    identity: Any,
    seeds: Sequence[int],
    live_baseline: Mapping[str, Any] | None = None,
) -> list[InterventionRecord]:
    """在隔离视图上逐条施加 Oracle 干预并重跑同批配对样本，记录恢复情况。

    探针只在离线链执行：它拿的是 :func:`~.oracle.build_cell_view` 装配出的**那一格轴视图**
    再叠加一条干预，与四格同一装配面（含同一份活跃基线绑定，否则恢复证据与矩阵各跑一棵树）；
    线上 store 与题集不被触碰。
    """
    from .matrix import fault_steps  # 探针与四格共用同一故障口径

    rows: list[InterventionRecord] = []
    questions = {str(row["id"]): row for row in case.get("questions") or []}
    snapshot = str((evidence.get("aligned") or {}).get("snapshot_version") or "")
    baseline = {
        f"{cell}:{row['question_id']}:{int(row['seed'])}": bool(row.get("passed"))
        for cell in CELLS
        for row in evidence["items"].get(cell, [])
    }
    for plan in case.get("interventions") or []:
        plan_id = str(plan.get("id") or "")
        spec = ORACLE_BY_ID.get(plan_id)
        if spec is None:
            raise InvalidMatrix(f"案例 {case.get('id')} 引用了未登记的 Oracle id: {plan_id or '?'}")
        cell = str(plan.get("cell") or "A")
        if cell not in CELLS:
            raise InvalidMatrix(f"Oracle 探针 {plan_id} 的格取值非法: {cell}")
        release, view = cell_setup(settings, case, cell, store, live_baseline=live_baseline)
        payload = dict(plan.get("injected") or {})
        named_view = str(plan.get("ontology_view") or "")
        if named_view:
            # 探针可以是「只把本体轴换到登记视图，其余一格配置不动」：注册内容取自版本化素材，
            # 不在探针载荷里另抄一份可能漂移的注册表。换轴即重装配，与叠加 overlay 不同。
            axes = dict(case.get("axes") or {})
            key = f"axis_{cell}"
            axis = dict(axes.get(key) or {})
            if axis.get("ontology") == named_view:
                raise InvalidMatrix(f"Oracle 探针 {plan_id} 的换轴无意义：{cell} 格本就用 {named_view}")
            axes[key] = {**axis, "ontology": named_view}
            release, view = cell_setup(settings, {**case, "axes": axes}, cell, store, live_baseline=live_baseline)
            payload = {"ontology_view": named_view, **payload}
        # 算子名只从登记契约取，不接受案例/请求侧自带——没有「顺手加个第七种注入」的通道。
        view = apply_intervention(view, {"id": plan_id, "operator": str(spec["operator"]), "injected": payload})
        harness = harness_for(settings, view.store, store)
        traces: list[dict[str, Any]] = []
        for question_id, question in questions.items():
            base_script = dict((view.store.question(question_id).script) or {})
            base_script["steps"] = apply_input_patch(base_script.get("steps") or [], question.get("input_patch") or {})
            for seed in seeds:
                steps, _faults = fault_steps(question, cell=cell, seed=int(seed), base_script=base_script)
                apply_data_fault(view.store, question, cell=cell, seed=int(seed))
                view.store.override_script(question_id, {**base_script, "steps": steps})
                side = await run_once(
                    harness,
                    question_id,
                    identity=identity,
                    cell=cell,
                    seed=int(seed),
                    release=release,
                    assets=view.assets,
                )
                judged = judge_question(store, question, side, snapshot=snapshot)
                traces.append(
                    {
                        "question_id": question_id,
                        "seed": int(seed),
                        "passed": bool(judged["passed"]),
                        "trace_id": side.trace_id,
                        "terminal": side.observed,
                    },
                )
        view.store.set_stale(None)
        # 恢复样本 = 探针格里"基线失败、注入后判分通过"的那些配对样本（同一题同一种子才可配对）。
        probe_keys = {
            f"{cell}:{item['question_id']}:{int(item['seed'])}"
            for item in traces
            if item.get("passed")
        }
        flips = sorted(key for key in probe_keys if baseline.get(key) is False)
        sample = next((item for item in traces if item.get("trace_id")), {})
        still_failed = sorted({str(item["question_id"]) for item in traces if not item.get("passed")})
        rows.append(
            InterventionRecord(
                id=plan_id,
                operator=str(spec["operator"]),
                stage=str(plan.get("stage") or ""),
                seam=str(spec["seam"]),
                cell=cell,
                injected=dict(view.injected.get("intervention", {}).get("injected") or {}),
                recovered=bool(flips),
                recovery_seeds=sorted({int(key.split(":")[2]) for key in flips}),
                recovered_samples=flips[:12],
                sufficient_improvement=len({int(key.split(":")[2]) for key in flips}) >= CONFIRM_MIN_RECOVERY_SEEDS,
                # §4.4 CAUTION：一次恢复只证明该环节是充分改善点，不能据此断言唯一根因。
                sole_cause=False,
                layer=str(spec["layer"]),
                evidence=[
                    {"trace_id": item["trace_id"], "question_id": item["question_id"], "seed": item["seed"], "terminal": item["terminal"]}
                    for item in traces
                    if item.get("trace_id")
                ][:12],
                result_note=(
                    f"{len(flips)}/{len(traces)} 条配对样本在注入后立即恢复判分"
                    + ("" if not still_failed else f"；仍失败 {still_failed}")
                    + (f"（示例 trace {sample.get('trace_id')}）" if sample.get("trace_id") else "")
                ),
            ),
        )
    return rows


def attach_confidence(
    diagnosis: dict[str, Any],
    interventions: Sequence[InterventionRecord],
    *,
    conflict_pp: float | None,
    tags: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, Any]:
    """把 Oracle 探针结果折进置信度：confirmed 需要多重独立证据，缺一律降级。"""
    failing = int(diagnosis.get("samples") or 0)
    if failing == 0:
        diagnosis["confidence"] = "insufficient" if not interventions else "probable"
        diagnosis["notes"].append("四格未见失败样本：本轮无根因可归，仅记录探针事实")
        return diagnosis

    primary = str(diagnosis.get("primary_layer") or "")
    primary_keys = {key for key, values in (tags or {}).items() if values and values[0] == primary}
    agreeing = [row for row in interventions if row.layer == primary and row.sufficient_improvement and set(row.recovered_samples) & primary_keys]
    # 只有能翻转**同一批被判到最早层的样本**的异层探针才构成并列解释；修的是另一种缺陷的探针不算。
    competing = [
        row
        for row in interventions
        if row.layer != primary and row.sufficient_improvement and set(row.recovered_samples) & primary_keys
    ]
    other_recovered = [row for row in interventions if row.sufficient_improvement and row.layer != primary]
    reasons: list[str]
    if agreeing and not competing:
        diagnosis["confidence"] = "confirmed"
        diagnosis["confirmed"] = len({key.split(":")[1] for key in primary_keys})
        reasons = [
            f"首偏离最早层 {primary} 与 Oracle {agreeing[0].operator} 的接缝一致",
            f"该探针在 ≥{CONFIRM_MIN_RECOVERY_SEEDS} 个种子上立即恢复同一批样本",
            "同案例内没有别的接缝能解释这批样本，可排除并列根因",
        ]
        if other_recovered:
            reasons.append(
                "另有 " + "、".join(f"{row.layer}={row.operator}" for row in other_recovered) + " 的恢复证据，但作用于其它失败样本，不参与本层确认",
            )
    elif agreeing or competing or other_recovered:
        diagnosis["confidence"] = "probable"
        picked = (agreeing or competing or other_recovered)[0]
        blockers = (
            "最早层与干预层不同"
            if picked.layer != primary
            else "存在能解释同一批样本的并列接缝"
            if competing
            else f"探针未在 ≥{CONFIRM_MIN_RECOVERY_SEEDS} 个种子上恢复"
        )
        reasons = [
            f"Oracle {picked.operator} 显示 {picked.layer} 是充分改善点",
            f"但{blockers}，不足以定唯一根因",
        ]
    else:
        diagnosis["confidence"] = "suspected"
        reasons = [f"已登记的 Oracle 干预均未恢复被判到 {primary} 的样本，按 §4.2 顺序落到下游或模型上限"]
    accuracy = diagnosis.get("attribution_accuracy")
    if accuracy is not None and accuracy < ATTRIBUTION_MIN_ACCURACY and diagnosis["confidence"] == "confirmed":
        diagnosis["confidence"] = "probable"
        reasons.append(f"归因准确率 {accuracy:.2%} 低于验收下限 {ATTRIBUTION_MIN_ACCURACY:.0%}，降级为 probable")
    if conflict_pp is not None:
        reasons.append(f"交互项 {conflict_pp:+.2f} pp 已计入判定，双层收益不可相加宣称")
    diagnosis["notes"].extend(reasons)
    fired = [f"{row['layer']}={row['weight']:.0%}" for row in diagnosis.get("layers") or [] if row["weight"]]
    diagnosis["notes"].append("七层权重分布（多标签，按失败样本占比）：" + ("、".join(fired) if fired else "无"))
    return diagnosis


__all__ = [
    "attach_confidence",
    "classify_sample",
    "declared_layer",
    "diagnose_cells",
    "first_deviation",
    "run_oracle_probes",
]
