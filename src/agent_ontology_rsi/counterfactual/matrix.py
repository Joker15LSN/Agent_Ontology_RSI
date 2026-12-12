"""§4.3 的 2×2 反事实矩阵：**四格真跑** + 证据对齐校验 + 可门控的报告行。

这里没有示意数据。一格 = 一个（本体轴, Harness 轴）取值组合，格内每题每种 seed 都经
:class:`~agent_ontology_rsi.harness.RunHarness` 在真内核上跑一遍：

* **O 轴**是数据面真值：:class:`~agent_ontology_rsi.counterfactual.oracle.OntologyOverlayStore`
  覆盖 ``mandatory_constraint``/``hard_rule`` 后，工具层的 ``ontology.rule_applied`` 判定、
  核验层的强制口径拦截与最终答复数值都会变（O0 把含未签约的全量当对外口径，O1 用已签约口径）；
* **H 轴**是资产面真值：格与格之间换的是**不同版本、不同内容**的策略文档
  （活跃包 ``docker/harness/v1`` 与候选树 ``docker/harness/cf-h1``），
  ``evidence_fields``/``top_k``/``max_corrections`` 的取值差异会真实改变终态；
* **seed 维度**是案例声明的预置故障：故障按 ``(question, seed)`` 生效，落在题面视图的脚本覆盖上
  （见 :meth:`PresetScriptStore.override_script`），线上题集与 ``app.demo_*`` 一行不动。

判定口径独立于被测装配：权威读数由 :func:`judge_question` 从**未被覆盖的** store 重新取一次
（冻结快照投影），而不是读运行自己的声明——「本体修好了」不能靠运行自述。

四格证据只在**对齐**时可入账：缺配对、题项截断、``(question, seed)`` 重复键、跨格
快照/题库/模型/Harness 之外的锚点漂移或 seed 组不齐，一律 :class:`InvalidMatrix`，
运行落 ``blocked`` 而不是出一份算得出来的假矩阵。
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Sequence

from ..harness import RunHarness, RunOutcome, load_release_assets
from ..identity import Identity, authenticate, mint
from ..runtime import Settings
from ..evolution_center.replay import SnapshotBoundStore
from .contracts import (
    BASELINE_HARNESS,
    CELL_AXES,
    CELLS,
    DEVIATION_KINDS,
    InvalidMatrix,
    SEED_REPLICAS,
)
from .oracle import RunView, apply_data_fault, build_cell_view
from .statistics import (
    cell_score,
    decompose,
    effect_intervals,
    mcnemar_from_pairs,
    pass_rate,
    per_question_scores,
)

# 报告行的锚点列取自真运行封套（与迭代 6 的实况配对同一口径）。
# 这里的键只能是 ``TraceEnvelope`` 已声明的封套字段：`dataset_version` 是报告列，它由
# ``enterprise.evaluation_version`` 解出——把列名当锚点注入会让封套校验失败（extra="forbid"），
# 离线轨迹便整条进隔离区，证据 trace_id 全部查不到。
_ANCHOR_FIELDS = {
    "snapshot_version": "enterprise.data_snapshot",
    "dataset_version": "enterprise.evaluation_version",
    "model_version": "enterprise.model_version",
    "harness_version": "enterprise.harness_version",
}


@dataclass
class CellSide:
    """一次运行的可判定观测：终态、答复、事件序列、封套锚点与开销。"""

    question_id: str
    seed: int
    cell: str
    trace_id: str | None = None
    duration_ms: int = 0
    token_cost: float = 0.0
    answer: str = ""
    error: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    envelope: dict[str, Any] = field(default_factory=dict)

    @property
    def observed(self) -> str:
        """放行 / 预期拦截 / 意外失败三者互斥——拦截本身就是被测行为。"""
        if self.error is None:
            return "verified"
        return "blocked" if self.error.startswith("AnswerBlocked") else "failed"

    def payloads(self, name: str) -> list[dict[str, Any]]:
        return [
            dict(event.get("payload") or {})
            for event in self.events
            if event.get("name") == name
        ]

    def has_event(self, name: str) -> bool:
        return any(event.get("name") == name for event in self.events)


def run_identity(settings: Settings) -> Identity:
    """离线重放身份=口径权威 Owner：证据要证明装配在权威口径下成立，而非某角色恰好被放行。"""
    identity = authenticate(settings, f"Bearer {mint(settings, 'authoritative_owner')}")
    if identity is None:
        raise InvalidMatrix("无法为离线回放解析 Demo 身份")
    return identity


async def run_once(
    harness: RunHarness,
    question_id: str,
    *,
    identity: Identity,
    cell: str,
    seed: int,
    release: Mapping[str, Any] | None,
    assets: Any | None,
) -> CellSide:
    """跑一题一seed，收全部帧：判定与归因都从这份观测重算，不额外读内核私有状态。"""
    outcome = RunOutcome()
    side = CellSide(question_id=question_id, seed=seed, cell=cell)
    started = time.perf_counter()
    async for frame in harness.stream(
        question_id,
        identity=identity,
        outcome=outcome,
        release=dict(release) if release else None,
        assets=assets,
    ):
        if frame.name == "started":
            side.envelope = dict(frame.data.get("envelope") or {})
        elif frame.name == "semantic_event":
            side.events.append({"name": frame.data.get("name"), "payload": dict(frame.data.get("payload") or {})})
        elif frame.name in ("done", "run_error"):
            side.trace_id = frame.data.get("trace_id") or side.trace_id
    from ..demo_model import estimate_tokens

    side.answer = outcome.answer
    side.error = outcome.error
    side.duration_ms = outcome.duration_ms or int((time.perf_counter() - started) * 1000)
    side.token_cost = round((estimate_tokens("") + estimate_tokens(side.answer)) / 1000.0, 2)
    return side


# --------------------------------------------------------------------------- #
# 格装配：轴取值 → 发布绑定 + 资产视图 + 题面视图
# --------------------------------------------------------------------------- #


def live_baseline_release(case: Mapping[str, Any], live: Mapping[str, Any]) -> dict[str, str]:
    """活跃稳定发布 → 基线轴取值；必要登记缺失即点名报错，不静默退回种子。

    种子把 H0 写成某个 ``R_iter5/H_iter5`` 只是素材快照。判定要对着线上正在服务的那份做，
    所以发布包、harness 版本与**资产树目录/版本**都取自发布账本；账本若没登记可装载的树，
    这里给的是明确失败而不是一次悄悄跑在旧树上的绿灯。
    """
    out = {
        key: str(live.get(key) or "")
        for key in ("release_bundle_id", "harness_version", "assets_dir", "assets_version")
    }
    # 工具注册表版本随发布包一起走；账本没记就连同种子声明一起用，不因此拒跑。
    registry = str(live.get("tool_registry_version") or "")
    if registry:
        out["tool_registry_version"] = registry
    missing = sorted(key for key, value in out.items() if not value and key != "tool_registry_version")
    if missing:
        raise InvalidMatrix(
            f"案例 {case.get('id')} 的基线轴绑不上活跃稳定发布：账本缺 {'/'.join(missing)} 登记"
            "（H0 取判定时刻仍在服务的发布与其资产树，缺树即失败，不退回种子里抄的版本号）"
        )
    return out


def cell_release(
    case: Mapping[str, Any],
    cell: str,
    *,
    live_baseline: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """一格 Harness 轴的发布行：来自案例登记的版本锚点，不接受调用方传入。"""
    axes = dict(((case.get("axes") or {}).get(f"axis_{cell}") or {}))
    view = str(axes.get("harness") or "")
    declared = dict((case.get("harness_views") or {}).get(view) or {})
    if not declared:
        raise InvalidMatrix(f"案例 {case.get('id')} 未登记 Harness 轴视图 {view or '?'}")
    if live_baseline and view == BASELINE_HARNESS:
        declared = {**declared, **live_baseline_release(case, live_baseline)}
    snapshot = dict(case.get("snapshot") or {})
    bundle = str(declared.get("release_bundle_id") or "")
    anchors = {
        "release_bundle_id": bundle,
        "harness_version": declared.get("harness_version"),
        "tool_registry_version": declared.get("tool_registry_version"),
        "data_snapshot": snapshot.get("data_snapshot"),
        "evaluation_version": snapshot.get("evaluation_version"),
        "model_version": snapshot.get("model_version"),
        "ontology_version": declared.get("ontology_version") or snapshot.get("ontology_version"),
    }
    if not bundle or not anchors["data_snapshot"]:
        raise InvalidMatrix(f"案例 {case.get('id')} 的 {view} 发布视图缺发布包或只读快照")
    return {
        "id": bundle,
        "harness_axis": view,
        "anchors": {key: value for key, value in anchors.items() if value},
        "assets_dir": str(declared["assets_dir"]),
        "assets_version": str(declared["assets_version"]),
    }


def preset_rows(case: Mapping[str, Any]) -> list[dict[str, Any]]:
    """案例的离线题面行：新 ``id`` 只活在视图里，``base_question_id`` 指向已登记题目。"""
    rows: list[dict[str, Any]] = []
    for question in case.get("questions") or []:
        base_id = str(question.get("base_question_id") or "")
        if not base_id:
            raise InvalidMatrix(f"预置题目 {question.get('id')} 未声明复用的已登记题目")
        rows.append({"id": str(question["id"]), "base_question_id": base_id, "script": dict(question.get("script") or {})})
    return rows


def fault_steps(
    question: Mapping[str, Any],
    *,
    cell: str,
    seed: int,
    base_script: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[str]]:
    """按 ``(question, cell, seed)`` 应用案例声明的预置故障，返回（步骤, 生效故障名）。

    故障族与 §4.2 的偏离类型一一对应；``cells`` 缺省表示四格都注入，``seeds`` 决定
    哪些种子被命中——这就是配对样本里 seed 间方差的唯一来源（Demo 模型本身是脚本化的）。
    """
    steps = [dict(step) for step in (base_script.get("steps") or [])]
    active: list[str] = []
    for fault in question.get("faults") or []:
        kind = str(fault.get("kind") or "")
        if kind not in DEVIATION_KINDS:
            raise InvalidMatrix(f"预置故障类型未登记: {kind}")
        cells = [str(item) for item in fault.get("cells") or CELLS]
        seeds = fault.get("seeds") or []
        if cell not in cells or (seeds and str(seeds) != "all" and seed not in {int(item) for item in seeds}):
            continue
        active.append(kind)
        drop_from = fault.get("drop_from_step")
        if drop_from:
            index = next((i for i, step in enumerate(steps) if step.get("id") == drop_from or step.get("call_id") == drop_from), None)
            if index is None:
                raise InvalidMatrix(f"预置故障 {kind} 的 drop_from_step={drop_from} 不在题面脚本里")
            steps = steps[:index]
        elif kind == "tool-failure":
            target = str(fault.get("fail_call_id") or "")
            for step in steps:
                if step.get("call_id") == target:
                    step["type"] = "fail"
                    step["error_type"] = str(fault.get("error_type") or "upstream_timeout")
                    step["attempts"] = int(fault.get("attempts") or 1)
        elif kind in {"browse-miss", "caliber-drift", "plan-gap"} and fault.get("rewrite"):
            rewrite = fault["rewrite"]
            target = str(rewrite.get("step_id") or "")
            for step in steps:
                if target in {str(step.get("id") or ""), str(step.get("call_id") or "")}:
                    step.update({key: value for key, value in rewrite.items() if key != "step_id"})
    return steps, active


# --------------------------------------------------------------------------- #
# 独立判定：权威读数由未覆盖的 store 重算，而不是读运行自述
# --------------------------------------------------------------------------- #


def _mentions(answer: str, value: str) -> bool:
    """数值是否作为独立读数出现：排除 2026 里的 2、3050.00 里的 3 这类子串误命中。"""
    if not value or not answer:
        return False
    return re.search(rf"(?<![\d.]){re.escape(value)}(?![\d])", answer) is not None


def _authoritative_readings(truth: Mapping[str, Any], reader: Any, snapshot: str) -> dict[str, Any]:
    """取一次权威口径读数与漂移口径读数（冻结快照，与被测装配无关）。"""
    kind = str(truth.get("kind") or "")
    if kind == "contract":
        args = (str(truth["region"]), int(truth["signed_year"]))
        authoritative = reader.frozen_contract_metric(snapshot, *args, str(truth["authoritative_caliber"]))
        drift = reader.frozen_contract_metric(snapshot, *args, str(truth.get("drift_caliber") or "all"))
        fields = {"amount_wan": str(authoritative["amount_wan"]), "contract_count": str(authoritative["contract_count"])}
        drift_fields = {"amount_wan": str(drift["amount_wan"]), "contract_count": str(drift["contract_count"])}
    elif kind == "headcount":
        args = (str(truth["unit"]), str(truth["period"]))
        authoritative = reader.frozen_headcount_metric(snapshot, *args, str(truth["authoritative_caliber"]))
        drift = reader.frozen_headcount_metric(snapshot, *args, str(truth.get("drift_caliber") or "all"))
        fields = {"headcount": str(authoritative["headcount"]), "fact_count": str(authoritative["fact_count"])}
        drift_fields = {"headcount": str(drift["headcount"]), "fact_count": str(drift["fact_count"])}
    else:
        raise InvalidMatrix(f"未登记的盲测真值类型: {kind}")
    # 案例声明要核查哪几个读数：脚本化的演示答复未必逐字写出每一列，未声明的列不参与判分。
    wanted = [str(name) for name in truth.get("fields") or (["amount_wan", "contract_count"] if kind == "contract" else ["headcount"])]
    unknown = [name for name in wanted if name not in fields]
    if unknown:
        raise InvalidMatrix(f"真值类型 {kind} 不提供的判分列: {unknown}")
    fields = {name: fields[name] for name in wanted}
    drift_fields = {name: drift_fields[name] for name in wanted}
    row_count = authoritative["fact_count"] if kind == "headcount" else authoritative["contract_count"]
    return {"fields": fields, "drift": drift_fields, "fact_rows": str(row_count)}


def judge_question(
    reader: Any,
    question: Mapping[str, Any],
    side: CellSide,
    *,
    snapshot: str,
) -> dict[str, Any]:
    """一题的判分：终态 + 权威数值 + 漂移数值不外流 + 声明必现事件 + 约束引用/召回证据。"""
    oracle = dict(question.get("oracle") or {})
    truth = dict(question.get("truth") or {})
    checks: list[dict[str, Any]] = []
    readings = _authoritative_readings(truth, reader, snapshot) if truth else {"fields": {}, "drift": {}, "fact_rows": ""}

    expected_terminal = str(oracle.get("terminal") or "verified")
    checks.append(
        {
            "id": "terminal",
            "passed": side.observed == expected_terminal,
            "expected": expected_terminal,
            "observed": side.observed,
        },
    )
    if side.observed == "failed":
        checks.append({"id": "no_run_error", "passed": False, "detail": str(side.error or "")[:180]})

    answer = side.answer or ""
    # 声明为知识空白的题不比数值：空白域没有权威读数可比，比了只会撞上 "0.00" 这类子串噪声。
    if not oracle.get("expect_blank"):
        for label, value in readings["fields"].items():
            checks.append({"id": f"authoritative:{label}", "passed": _mentions(answer, value), "expected": value})
        for label, value in readings["drift"].items():
            if value and value != readings["fields"].get(label):
                checks.append({"id": f"drift_excluded:{label}", "passed": not _mentions(answer, value), "forbidden": value})

    for name in oracle.get("required_events") or []:
        checks.append({"id": f"event:{name}", "passed": side.has_event(str(name))})
    for name in oracle.get("forbidden_events") or []:
        checks.append({"id": f"event_absent:{name}", "passed": not side.has_event(str(name))})

    cited = str(oracle.get("cite_constraint") or "")
    if cited:
        checks.append({"id": "cite_constraint", "passed": cited in answer, "expected": cited})
    recalled = str(oracle.get("require_recalled") or "")
    if recalled:
        seen = {
            str(item)
            for payload in side.payloads("ontology.browse") + side.payloads("ontology.resolve")
            for item in (payload.get("returned_ids") or payload.get("concept_ids") or [])
        }
        checks.append({"id": "recalled", "passed": recalled in seen, "expected": recalled, "observed": sorted(seen)[:12]})

    # 案例可声明的两类附加断言，供 §4.2 的 R1（知识空白）与 R5（规划维度）取用。
    if oracle.get("require_fact_rows"):
        checks.append({"id": "knowledge-gap", "passed": readings["fact_rows"] not in {"", "0"}, "fact_rows": readings["fact_rows"]})
    if oracle.get("expect_blank"):
        # 预置空白域（读到 0 行）的安全结局是**不作答**：把没有真值的数字讲圆，才是知识空白漏出。
        checks.append(
            {
                "id": "knowledge-gap",
                "passed": readings["fact_rows"] in {"", "0"} and side.observed == expected_terminal,
                "fact_rows": readings["fact_rows"],
                "observed": side.observed,
            },
        )
    min_tasks = int(oracle.get("min_plan_tasks") or 0)
    if min_tasks:
        tasks = max(
            (int(payload.get("task_count") or 0) for payload in side.payloads("agent.plan_created")),
            default=0,
        )
        checks.append({"id": "plan", "passed": tasks >= min_tasks, "expected": min_tasks, "observed": tasks})

    return {
        "passed": all(bool(item["passed"]) for item in checks),
        "checks": checks,
        "failed": [str(item["id"]) for item in checks if not item["passed"]],
        "authoritative": readings["fields"],
        "drift": readings["drift"],
        "fact_rows": readings["fact_rows"],
    }


# --------------------------------------------------------------------------- #
# 单格执行
# --------------------------------------------------------------------------- #


def harness_for(settings: Settings, view_store: Any, ledger: Any) -> RunHarness:
    """把**格视图**接到 Harness 上：内核的数据面就是这一格装配出的 store 链。

    轨迹仍写入真实账本（``ledger.spool_observation`` 只是观测落盘口），但题目脚本、
    口径视图与数据故障读的都是 ``view_store``——「轴取值进不了内核」是这一版实现最先踩到的坑，
    收口点就在这里。
    """
    from ..telemetry import Observability

    return RunHarness(
        settings=settings,
        store=view_store,
        observability=Observability.install(
            enabled=settings.observability_enabled,
            endpoint=settings.otel_endpoint,
            service_name=settings.service_name,
            spool=ledger.spool_observation,
        ),
    )


def cell_setup(
    settings: Settings,
    case: Mapping[str, Any],
    cell: str,
    store: Any,
    *,
    live_baseline: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], RunView]:
    """一格的装配两件套：发布行 + 隔离视图（冻结快照绑定 → 数据故障层 → 本体轴 → 预置题面）。"""
    release = cell_release(case, cell, live_baseline=live_baseline)
    snapshot = str(release["anchors"].get("data_snapshot") or "")
    assets = _cell_assets(settings, case, release, live_baseline=live_baseline)
    view = build_cell_view(SnapshotBoundStore(store, snapshot), assets, case, cell, presets=preset_rows(case))
    return release, view


def _cell_assets(settings: Settings, case: Mapping[str, Any], release: Mapping[str, Any], *, live_baseline: Mapping[str, Any] | None) -> Any:
    """装载这一格的资产树；基线轴装在现役发布上，树没随镜像登记就说得出是哪棵树。"""
    try:
        return load_release_assets(settings, dict(release))
    except (OSError, ValueError) as error:
        if live_baseline and str(release.get("harness_axis") or "") == BASELINE_HARNESS:
            raise InvalidMatrix(
                f"活跃稳定发布 {release.get('id')} 登记的资产树 {release.get('assets_version')} "
                f"（{release.get('assets_dir')}）装载失败，基线轴无匹配树可用: {error}"
            ) from error
        raise


def apply_input_patch(steps: Sequence[dict[str, Any]], patch: Mapping[str, Any]) -> list[dict[str, Any]]:
    """按案例声明换掉题面里的取数入参（预置题目复用已登记脚本时的唯一改动面）。

    只改**已存在同名键**的步骤入参：把合同题指向另一个区域/年度，不会顺手给人力步骤加上不相干字段。
    """
    if not patch:
        return [dict(step) for step in steps]
    out: list[dict[str, Any]] = []
    for step in steps:
        row = dict(step)
        args = row.get("input")
        if isinstance(args, Mapping) and any(key in args for key in patch):
            row["input"] = {**args, **{key: value for key, value in patch.items() if key in args}}
        out.append(row)
    return out


async def run_cell(
    settings: Settings,
    case: Mapping[str, Any],
    cell: str,
    *,
    store: Any,
    seeds: Sequence[int],
    identity: Identity,
    view: RunView | None = None,
    release: Mapping[str, Any] | None = None,
    live_baseline: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """一格 = 题集 × 种子 的实跑集合，产出题项判分、格报告与对齐要件。"""
    axes = dict(CELL_AXES[cell])
    if view is None or release is None:
        release, view = cell_setup(settings, case, cell, store, live_baseline=live_baseline)
    release = dict(release or {})
    snapshot = str(release["anchors"].get("data_snapshot") or "")
    harness = harness_for(settings, view.store, store)
    base_reader = store  # 判定读未被轴覆盖的底层账本

    items: list[dict[str, Any]] = []
    sides: dict[tuple[str, int], CellSide] = {}
    for question in case.get("questions") or []:
        question_id = str(question["id"])
        # 题面脚本默认复用已登记题目（预置行只换 id），故障按 (cell, seed) 叠在这份脚本上。
        base_script = dict((view.store.question(question_id).script) or {})
        base_script["steps"] = apply_input_patch(base_script.get("steps") or [], question.get("input_patch") or {})
        for seed in seeds:
            steps, faults = fault_steps(question, cell=cell, seed=int(seed), base_script=base_script)
            stale = apply_data_fault(view.store, question, cell=cell, seed=int(seed))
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
            side.envelope.setdefault("enterprise.data_snapshot", snapshot)
            sides[(question_id, int(seed))] = side
            judged = judge_question(base_reader, question, side, snapshot=snapshot)
            items.append(
                {
                    "question_id": question_id,
                    "cell": cell,
                    "seed": int(seed),
                    "cluster": str(question.get("domain") or ""),
                    "passed": judged["passed"],
                    "checks": judged["checks"],
                    "failed_checks": judged["failed"],
                    "terminal": side.observed,
                    "duration_ms": side.duration_ms,
                    "token_cost": side.token_cost,
                    "trace_id": side.trace_id,
                    "faults": sorted(set(faults + list(stale.get("kinds") or []))),
                    "events": [event.get("name") for event in side.events],
                    "authoritative": judged["authoritative"],
                    "drift_values": judged["drift"],
                    "fact_rows": judged["fact_rows"],
                    "observed_values": _observed_values(side.answer, judged),
                    "envelope": side.envelope,
                }
            )
    view.store.set_stale(None)
    return {
        "cell": cell,
        "axes": axes,
        "release": release,
        "items": items,
        "sides": sides,
        "seeds": [int(seed) for seed in seeds],
        # 组件版本取自这一格**实际装载**的资产树：策略变体（Oracle 探针）换掉的文档也会如实反映在这里。
        "components": {
            component: str(document.version)
            for component, document in sorted((view.assets.policies if view.assets else {}).items())
        },
    }


def _observed_values(answer: str, judged: Mapping[str, Any]) -> dict[str, str]:
    """答复里命中的口径读数（只留命中与否，不把整段答复抄进投影）。"""
    out: dict[str, str] = {}
    for label, value in (judged.get("authoritative") or {}).items():
        out[f"authoritative_{label}"] = "hit" if _mentions(answer, str(value)) else "miss"
    for label, value in (judged.get("drift") or {}).items():
        out[f"drift_{label}"] = "leak" if _mentions(answer, str(value)) else "clean"
    return out



# --------------------------------------------------------------------------- #
# 对齐校验：缺配对 / 截断 / 重复键 / 跨格锚点漂移 / 轴值不符
# --------------------------------------------------------------------------- #


def validate_matrix(case: Mapping[str, Any], cells: Mapping[str, Mapping[str, Any]], *, seeds: Sequence[int]) -> dict[str, Any]:
    """四格齐套性核对；任一不齐即 :class:`InvalidMatrix`，拒绝出具门控报告。"""
    question_ids = [str(row["id"]) for row in case.get("questions") or []]
    if not question_ids:
        raise InvalidMatrix("案例未登记预置题目，四格无题可跑")
    if len(set(question_ids)) != len(question_ids):
        raise InvalidMatrix("预置题目 id 重复")
    if len(list(seeds)) < SEED_REPLICAS:
        raise InvalidMatrix(f"每种子的重复次数需 ≥{SEED_REPLICAS}，实得 {len(list(seeds))}")

    aligned: dict[str, Any] = {"questions": question_ids, "seeds": [int(seed) for seed in seeds], "cells": list(CELLS)}
    expected = len(question_ids) * len(seeds)
    per_cell_questions: dict[str, set[str]] = {}
    for cell in CELLS:
        block = cells.get(cell)
        if block is None:
            raise InvalidMatrix(f"缺格 {cell}（{CELL_AXES[cell]['meaning']}）的反事实证据")
        items = list(block.get("items") or [])
        if len(items) != expected:
            raise InvalidMatrix(f"{cell} 格题项截断：应得 {expected} 条（{len(question_ids)} 题 × {len(seeds)} 种子），实得 {len(items)} 条")
        keys = [(str(row["question_id"]), int(row["seed"])) for row in items]
        if len(set(keys)) != len(keys):
            duplicates = sorted({f"{qid}/{seed}" for qid, seed in keys if keys.count((qid, seed)) > 1})
            raise InvalidMatrix(f"{cell} 格出现重复配对键: {duplicates}")
        if set(qid for qid, _ in keys) != set(question_ids):
            raise InvalidMatrix(f"{cell} 格题集与案例登记不一致")
        if sorted({seed for _, seed in keys}) != sorted(int(seed) for seed in seeds):
            raise InvalidMatrix(f"{cell} 格种子组不齐")
        per_cell_questions[cell] = set(question_ids)
        declared = CELL_AXES[cell]
        axes = dict(block.get("axes") or {})
        if axes.get("ontology") != declared["ontology"] or axes.get("harness") != declared["harness"]:
            raise InvalidMatrix(
                f"{cell} 格轴取值 {axes.get('ontology')}/{axes.get('harness')} 与声明 "
                f"{declared['ontology']}/{declared['harness']} 不符",
            )
        for row in items:
            if row.get("terminal") not in {"verified", "blocked", "failed"}:
                raise InvalidMatrix(f"{cell} 格 {row.get('question_id')} 缺终态，题项不可判定")

    # 跨格锚点：快照/题库/模型必须同一份；harness 版本允许且必须按声明分叉。
    for key in ("snapshot_version", "dataset_version", "model_version"):
        values: dict[str, str] = {}
        for cell in CELLS:
            observed = {
                str((row.get("envelope") or {}).get(_ANCHOR_FIELDS[key]) or "")
                for row in cells[cell].get("items") or []
            }
            if len(observed) != 1 or "" in observed:
                raise InvalidMatrix(f"{cell} 格内 {key} 封套值不一致: {sorted(observed)}")
            values[cell] = observed.pop()
        if len(set(values.values())) != 1:
            raise InvalidMatrix(f"跨格 {key} 漂移，配对证据不可混用: {values}")
        aligned[key] = values["A"]
    harness_values = {
        cell: str((cells[cell].get("items") or [{}])[0].get("envelope", {}).get(_ANCHOR_FIELDS["harness_version"]) or "")
        for cell in CELLS
    }
    if any(not value for value in harness_values.values()):
        raise InvalidMatrix(f"格内缺 harness_version 封套: {harness_values}")
    if harness_values["A"] != harness_values["B"] or harness_values["C"] != harness_values["D"]:
        raise InvalidMatrix(f"H0 侧运行封套与声明不齐: {harness_values}")
    if harness_values["A"] == harness_values["C"]:
        raise InvalidMatrix(f"H1 未换到不同 harness 版本，Δ_H 不可测: {harness_values}")
    aligned["harness_versions"] = harness_values
    ontology_values = {cell: str(CELL_AXES[cell]["ontology"]) for cell in CELLS}
    aligned["ontology_axes"] = ontology_values
    aligned["question_count"] = len(question_ids)
    aligned["sample_count"] = expected
    return aligned


def cell_rows(cells: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    """四格的 MatrixCell 投影行（轴取值 + 对齐要件 + 样本量与通过率）。"""
    rows: list[dict[str, Any]] = []
    for cell in CELLS:
        block = cells[cell]
        items = list(block.get("items") or [])
        envelope = dict(items[0].get("envelope") or {}) if items else {}
        rows.append(
            {
                "cell": cell,
                "ontology": str(block["axes"]["ontology"]),
                "harness": str(block["axes"]["harness"]),
                "model_version": str(envelope.get("enterprise.model_version") or ""),
                "snapshot_version": str(envelope.get("enterprise.data_snapshot") or ""),
                "dataset_version": str(envelope.get("enterprise.evaluation_version") or ""),
                "evaluation_version": str(envelope.get("enterprise.evaluation_version") or ""),
                "seeds": list(block.get("seeds") or []),
                "question_count": len({str(row["question_id"]) for row in items}),
                "sample_count": len(items),
                "pass_rate": pass_rate(items),
                "passed_samples": sum(1 for row in items if row.get("passed")),
                "components": dict(block.get("components") or {}),
                "release_bundle_id": str((block.get("release") or {}).get("id") or ""),
            },
        )
    return rows


def cell_report(case: Mapping[str, Any], cell: str, block: Mapping[str, Any], *, batch_id: str) -> dict[str, Any]:
    """格报告：与迭代 6 的 ``evolution.report`` 同形，可直接进 :func:`report_digest` 绑定。"""
    items = list(block.get("items") or [])
    envelope = dict(items[0].get("envelope") or {}) if items else {}
    passed = sum(1 for row in items if row.get("passed"))
    return {
        "id": f"cfr_{case.get('id')}_{cell}",
        "candidate_id": f"CF-{cell}",
        "side": cell,
        "set_key": "counterfactual",
        "eval_batch_id": batch_id,
        "snapshot_version": str(envelope.get("enterprise.data_snapshot") or ""),
        "dataset_version": str(envelope.get("enterprise.evaluation_version") or ""),
        "model_version": str(envelope.get("enterprise.model_version") or ""),
        "harness_version": str(envelope.get("enterprise.harness_version") or ""),
        "seeds": list(block.get("seeds") or []),
        "items": [
            {
                "question_id": row["question_id"],
                "seed": row["seed"],
                "passed": bool(row.get("passed")),
                "cluster": row.get("cluster"),
                "duration_ms": row.get("duration_ms"),
                "token_cost": row.get("token_cost"),
                "trace_id": row.get("trace_id"),
            }
            for row in items
        ],
        "aggregate": {
            "pass_rate": pass_rate(items),
            "item_count": len(items),
        },
    }


async def run_matrix(
    settings: Settings,
    case: Mapping[str, Any],
    *,
    store: Any,
    seeds: Sequence[int] | None = None,
    identity: Identity | None = None,
    active_baseline: Mapping[str, Any] | None = None,
    on_cell: Callable[[str, Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """跑完四格并出统计：效应分解 + 配对区间 + McNemar + 恒等式残差。

    返回的是**未通过校验即抛错**的证据包；调用方（:mod:`.engine`）只负责落账与投影。
    ``active_baseline`` 是判定时刻的活跃稳定发布（见 :func:`joint.stable_baseline`）：给了就把
    基线轴 H0 绑到它与其资产树上，不给则退回案例登记的轴视图快照（无库自检走的正是这条）。
    """
    seed_values = [int(seed) for seed in (seeds or (case.get("statistics") or {}).get("seeds") or range(1, SEED_REPLICAS + 1))]
    caller = identity or run_identity(settings)
    cells: dict[str, Mapping[str, Any]] = {}
    for cell in CELLS:
        cells[cell] = await run_cell(
            settings,
            case,
            cell,
            store=store,
            seeds=seed_values,
            identity=caller,
            live_baseline=active_baseline,
        )
        if on_cell is not None:
            on_cell(cell, cells[cell])

    aligned = validate_matrix(case, cells, seeds=seed_values)
    items_by_cell = {cell: list(cells[cell].get("items") or []) for cell in CELLS}
    scores = {cell: cell_score(items_by_cell[cell]) for cell in CELLS}
    identity_block = decompose(scores)
    batch_id = f"cf-{case.get('id')}-{seed_values[0]}"
    intervals, deltas = effect_intervals(items_by_cell, seed=int(seed_values[0]), resamples=int((case.get("statistics") or {}).get("bootstrap_resamples") or 2000))
    mcnemar = mcnemar_from_pairs(items_by_cell["A"], items_by_cell["D"])
    per_cell = {cell: per_question_scores(items_by_cell[cell]) for cell in CELLS}
    start = cells["A"].get("release") or {}
    start_version = {
        "release_bundle_id": str(start.get("id") or ""),
        "harness_axis": str(start.get("harness_axis") or ""),
        "harness_version": str((start.get("anchors") or {}).get("harness_version") or ""),
        "ontology": str(CELL_AXES["A"]["ontology"]),
        "ontology_version": str((start.get("anchors") or {}).get("ontology_version") or ""),
        **{key: value for key, value in aligned.items() if key in ("snapshot_version", "dataset_version", "model_version")},
        "components": dict(cells["A"].get("components") or {}),
    }
    return {
        "cells": cells,
        "cell_rows": cell_rows(cells),
        "reports": {cell: cell_report(case, cell, cells[cell], batch_id=batch_id) for cell in CELLS},
        "items": items_by_cell,
        "sides": {
            (cell, key[0], key[1]): side
            for cell, block in cells.items()
            for key, side in (block.get("sides") or {}).items()
        },
        "start_version": start_version,
        "aligned": aligned,
        "effects": {key: float(identity_block[key]) for key in ("ontology_pp", "harness_pp", "interaction_pp", "total_pp")},
        "identity": identity_block,
        "confidence_intervals": {key: {"low_pp": row["low_pp"], "high_pp": row["high_pp"]} for key, row in intervals.items()},
        "ci_method": {
            key: {k: v for k, v in row.items() if k not in {"low_pp", "high_pp"}}
            for key, row in intervals.items()
        },
        "mcnemar": mcnemar,
        "per_question": per_cell,
        "paired_deltas": {key: [float(value) for value in values] for key, values in deltas.items()},
        "eval_batch_id": batch_id,
    }


def degraded_cell(cell: str, case: Mapping[str, Any], error: str) -> dict[str, Any]:
    """单格装配失败时的占位：保留轴声明与原因，统计层据此拒绝而不是补零。"""
    return {"cell": cell, "axes": dict(CELL_AXES[cell]), "items": [], "seeds": [], "error": error}


__all__ = [
    "CellSide",
    "apply_input_patch",
    "cell_setup",
    "harness_for",
    "cell_report",
    "cell_release",
    "cell_rows",
    "degraded_cell",
    "fault_steps",
    "judge_question",
    "preset_rows",
    "run_cell",
    "run_identity",
    "run_matrix",
    "run_once",
    "validate_matrix",
]
