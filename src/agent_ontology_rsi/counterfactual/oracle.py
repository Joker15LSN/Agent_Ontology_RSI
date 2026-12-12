"""§4.4 六类 Oracle Intervention 的离线落地：只读适配器 + 单组件策略变体。

设计约束写在类型里，而不是靠注释提醒：

* **不改共享状态**。本体轴与知识注入都是 store 的**只读视图**（与迭代 6 的
  :class:`evolution_center.replay.SnapshotBoundStore` 同款：接口与 :class:`RuntimeData`
  协议同形，内核与核验层感知不到替换），预置故障脚本同理——线上 ``app.demo_question``
  与 ``app.demo_*`` 一行不动，因此「人为注入 Oracle 信号到普通线上请求」在结构上不成立；
* **接缝逐字对齐 §4.4 表格**。Ontology / Tool Result 走数据面接缝（MCP 路由 / PG 候选快照
  的等价物即 store 适配器），Retrieval / Context / Plan / Verification 走
  ``MiddlewareBase`` 已绑定的**策略文档**——内核从资产树读这些文档，换文档即换行为，
  不需要也不允许改内核代码；
* **每次干预都留痕**。:func:`describe_intervention` 产出的记录带算子、接缝、注入内容摘要、
  作用组件与生效格，供 :mod:`.diagnosis` 与 HTTP 投影引用授权范围内的证据锚点。
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Mapping, Sequence

from ..kernel.assets import HarnessAssets, PolicyDocument
from .contracts import CELLS, DEVIATION_KINDS, InvalidMatrix, ORACLE_BY_ID

# Oracle Retrieval 放宽的检索预算：Top-K 提高、分数下限放宽（与迭代 6 的 ACE 增量同思路）。
RETRIEVAL_ORACLE_PATCH = {"top_k": 8, "score_floor": 0.30}
# Oracle Context：把强制口径与约束标识置顶并提高钉住预算，演示「规则丢失」类上下文缺陷。
# ``trigger_ratio`` 的上界不是风格问题：内核用这份文档构造 AgentScope 的 ``ContextConfig``，
# 而它声明 ``gt=0, le=0.9``——越界的取值会在装配那一刻抛 ValidationError，探针必然跑不动。
CONTEXT_ORACLE_PATCH = {"max_pin_blocks": 6, "trigger_ratio": 0.90, "reserve_ratio": 0.20}
# Oracle Verification：注入标准口径核验规则（提高自纠偏预算并收紧证据字段集合）。
VERIFICATION_ORACLE_PATCH = {"max_corrections": 3, "evidence_fields": ["amount_wan", "contract_count", "headcount", "signed_year"]}


@dataclass
class RunView:
    """一次离线重放实际面对的装配：store 视图 + 资产视图 + 可读留痕。"""

    store: Any
    assets: HarnessAssets | None
    injected: dict[str, Any] = field(default_factory=dict)


# --------------------------------------------------------------------------- #
# 数据面接缝：本体轴与标准结果注入
# --------------------------------------------------------------------------- #


class OntologyOverlayStore:
    """本体只读视图：覆盖强制口径约束、追加别名/映射/约束、或撤下概念。

    ``constraint`` 覆盖 :meth:`mandatory_constraint`——这是「本体是否正确表达
    Term/Mapping/Relation/Constraint」最直接的开关：O0 注册的是草稿口径约束
    （把含未签约的全量当作对外口径），O1 注册权威已签约口径。工具层据此判定
    ``ontology.rule_applied.applied``，核验层据此决定是否阻断答复，所以本体缺陷会
    真实改变终态与答案数值，而不是只改一个标签。
    """

    def __init__(
        self,
        base: Any,
        *,
        constraint: Mapping[str, Any] | None = None,
        aliases: Sequence[Mapping[str, Any]] = (),
        mappings: Sequence[Mapping[str, Any]] = (),
        constraints: Sequence[Mapping[str, Any]] = (),
        drop_concepts: Sequence[str] = (),
        hard_rules: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self.base = base
        self.constraint = dict(constraint) if constraint else None
        self.aliases = [dict(row) for row in aliases]
        self.mappings = [dict(row) for row in mappings]
        self.constraints = [dict(row) for row in constraints]
        self.drop_concepts = {str(item) for item in drop_concepts}
        self.hard_rules = dict(hard_rules or {})

    def mandatory_constraint(self) -> dict[str, Any]:
        if self.constraint is not None:
            return dict(self.constraint)
        return self.base.mandatory_constraint()

    def hard_rule(self, tool: str) -> dict[str, Any] | None:
        if tool in self.hard_rules:
            return dict(self.hard_rules[tool])
        return self.base.hard_rule(tool)

    def browse_terms(self, query: str) -> dict[str, Any]:
        result = dict(self.base.browse_terms(query))
        ids = [str(item) for item in result.get("returned_ids") or []]
        scores = [float(item) for item in result.get("scores") or []]
        for alias in self.aliases:
            needle = str(alias.get("match") or "")
            concept = str(alias.get("concept_id") or "")
            if not concept or concept in ids or not needle:
                continue
            if needle in query or query in needle or needle.lower() in query.lower():
                ids.append(concept)
                scores.append(float(alias.get("score", 0.8)))
        pairs = sorted(
            zip(ids, scores),
            key=lambda pair: (-float(pair[1]), str(pair[0])),
        )
        kept = [pair for pair in pairs if str(pair[0]) not in self.drop_concepts]
        return {
            "returned_ids": [str(item[0]) for item in kept],
            "scores": [float(item[1]) for item in kept],
            "ontology_overlay": bool(self.aliases or self.drop_concepts),
        }

    def resolve_semantics(self, concept_ids: Sequence[str]) -> dict[str, Any]:
        wanted = [str(item) for item in concept_ids if str(item) not in self.drop_concepts]
        resolved = dict(self.base.resolve_semantics(wanted))
        mappings = [dict(row) for row in resolved.get("mappings") or []]
        constraints = [dict(row) for row in resolved.get("constraints") or []]
        mapping_ids = [str(row) for row in resolved.get("mapping_ids") or []]
        constraint_ids = [str(row) for row in resolved.get("constraint_ids") or []]
        for row in self.mappings:
            concept = str(row.get("concept_id") or "")
            if concept in wanted and str(row.get("mapping_id")) not in mapping_ids:
                mappings.append(dict(row))
                mapping_ids.append(str(row.get("mapping_id")))
        for row in self.constraints:
            concept = str(row.get("concept_id") or "")
            if concept in wanted and str(row.get("constraint_id")) not in constraint_ids:
                constraints.append(dict(row))
                constraint_ids.append(str(row.get("constraint_id")))
        resolved.update(
            {
                "mappings": mappings,
                "constraints": constraints,
                "mapping_ids": mapping_ids,
                "constraint_ids": constraint_ids,
                "ontology_overlay": bool(self.mappings or self.constraints or self.drop_concepts),
            },
        )
        return resolved

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)


class DataFaultStore:
    """数据平台故障视图：把某个口径的读数换成**未刷新的陈旧聚合**。

    与 Oracle Tool Result 用的是同一处接缝，方向相反：这里注入的是坏数据，用来演示
    §4.2 的 R6（工具/数据平台故障）——装配自述完全正常（查询遵循了强制口径、核验放行、
    答复带着约束标识），但答复里的业务数值与冻结快照重算的权威读数不一致。
    判定侧读的是未被本层覆盖的账本（见 :func:`matrix.judge_question` 的 ``base_reader``），
    所以这种偏差只有独立重算能发现，运行自己看不出来。

    这一层只存在于离线视图：线上 ``app.demo_*`` 与真实 store 不带 ``set_stale``，
    普通请求无法走到这里（§4.4 的接缝约束）。
    """

    def __init__(self, base: Any) -> None:
        self.base = base
        self._stale: dict[str, Any] = {}

    def set_stale(self, payload: Mapping[str, Any] | None) -> None:
        """按 ``(question, seed)`` 装载陈旧读数；传空即恢复真实聚合。"""
        self._stale = {key: dict(value) for key, value in (payload or {}).items() if value}

    @property
    def stale_active(self) -> bool:
        return bool(self._stale)

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        row = dict(self.base.contract_metric(region, signed_year, caliber))
        patch = self._stale.get("contract")
        if patch:
            row.update(patch)
            row["stale_injected"] = True
        return row

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]:
        row = dict(self.base.headcount_metric(unit, period, caliber))
        patch = self._stale.get("headcount")
        if patch:
            row.update(patch)
            row["stale_injected"] = True
        return row

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)


class ToolResultOverlayStore:
    """标准查询结果注入：把已核验的权威读数替换进数据工具返回体。

    「若任务立即恢复正确」在这里可观测——漂移的口径读数被换成权威口径读数后，
    答复里的业务数值随工具结果改变，核验层的证据回溯检查也随即成立。
    """

    def __init__(self, base: Any, *, contract: Mapping[str, Any] = (), headcount: Mapping[str, Any] = ()) -> None:
        self.base = base
        self.contract = dict(contract)
        self.headcount = dict(headcount)

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        row = dict(self.base.contract_metric(region, signed_year, caliber))
        row.update(self.contract)
        row["oracle_injected"] = bool(self.contract)
        return row

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]:
        row = dict(self.base.headcount_metric(unit, period, caliber))
        row.update(self.headcount)
        row["oracle_injected"] = bool(self.headcount)
        return row

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)


class PresetScriptStore:
    """预置故障/预置场景的题面视图：题目录像仍来自版本化种子，脚本按 case 预设替换。

    新案例的 ``id`` 只存在于离线视图里（``base_question_id`` 指向它复用的已登记题目），
    所以工作台上的预置实验不会往在线题集里塞新条目。
    """

    def __init__(self, base: Any, presets: Sequence[Mapping[str, Any]]) -> None:
        self.base = base
        self.presets = {str(row["id"]): dict(row) for row in presets}
        self._overrides: dict[str, Any] = {}

    def override_script(self, question_id: str, script: Mapping[str, Any]) -> None:
        self._overrides[question_id] = dict(script)

    def question(self, question_id: str) -> Any:
        preset = self.presets.get(question_id)
        source_id = str((preset or {}).get("base_question_id") or question_id)
        row = self.base.question(source_id)
        if row is None:
            return None
        script = self._overrides.get(question_id) or (preset or {}).get("script")
        if not script:
            # 预置行可以只换 id（复用已登记题目的脚本），故障注入由 override_script 逐种子叠加。
            return replace(row, id=question_id) if question_id != source_id else row
        return replace(row, id=question_id, script=dict(script), scenario=str(row.scenario))

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)


# --------------------------------------------------------------------------- #
# MiddlewareBase 策略接缝：单组件文档变体
# --------------------------------------------------------------------------- #


def policy_variant(assets: HarnessAssets, component: str, patch: Mapping[str, Any]) -> HarnessAssets:
    """替换一个组件的策略文档正文（返回新实例，原资产树不变）。

    内核的 ``RetrievalPolicy`` / ``HardRulePinning`` / ``AnswerGate`` 都从
    ``assets.policy(component).body`` 读参数，因此这是 §4.4 声明的接缝上唯一正当的
    干预方式：版本化资产换了，行为就换；``_check_references`` 只在装载时跑，
    变体只动已存在组件的取值，不引入清单外的工具、租户或业务域。
    """
    document = assets.policies.get(component)
    if document is None:
        raise KeyError(f"资产树未登记组件 {component}，无法施加 Oracle 干预")
    version = str(patch.get("version") or f"{document.version}+oracle")
    body = {**document.body, **{key: value for key, value in patch.items() if key != "version"}}
    variant = replace(document, version=version, body=body)
    return replace(assets, policies={**assets.policies, component: variant})


# 算子 → (作用组件, 默认策略补丁)。数据面算子不在此表，走上面的适配器。
_POLICY_OPERATORS: dict[str, tuple[str, Mapping[str, Any]]] = {
    "Oracle Retrieval": ("ontology_retrieval", RETRIEVAL_ORACLE_PATCH),
    "Oracle Context": ("context_engineering", CONTEXT_ORACLE_PATCH),
    "Oracle Verification": ("verification", VERIFICATION_ORACLE_PATCH),
}
_PLAN_HINT_COMPONENT = "planning"


def intervention_patch(operator: str, injected: Mapping[str, Any] | None) -> tuple[str, dict[str, Any]]:
    """算子 → (作用组件, 与登记默认值合并后的策略补丁)；数据面算子没有策略补丁。"""
    entry = _POLICY_OPERATORS.get(str(operator or ""))
    if entry is None:
        return "", {}
    component, defaults = entry
    return component, {**defaults, **dict((injected or {}).get("policy") or {})}


def policy_feasibility(component: str, body: Mapping[str, Any]) -> str | None:
    """预检一份策略文档能否在它绑定的接缝上装配，非法即返回点名原因（None 即合法）。

    唯一有上游定义域可依的是上下文压缩预算：内核拿这份文档构造 AgentScope 的
    :class:`~agentscope.agent.ContextConfig`，越界的取值不会退回默认值，而是在装配那一刻
    抛 ValidationError——种子若登记了它，每条探针都会以运行期异常收口，看起来像"注入无效"。
    因此取值域在这里就按构造器本身校验一次，而不是另抄一份数字边界。
    """
    if component != "context_engineering":
        return None
    from agentscope.agent import ContextConfig
    from pydantic import ValidationError

    try:
        ContextConfig(
            trigger_ratio=float(body.get("trigger_ratio") or 0.8),
            reserve_ratio=float(body.get("reserve_ratio") or 0.1),
        )
    except (TypeError, ValueError, ValidationError) as error:
        return f"context_engineering 的压缩预算无法构造内核 ContextConfig：{str(error).splitlines()[0]}"
    return None



# --------------------------------------------------------------------------- #
# 干预装配：唯一被离线引擎调用的界面
# --------------------------------------------------------------------------- #


def build_cell_view(
    store: Any,
    assets: HarnessAssets | None,
    case: Mapping[str, Any],
    cell: str,
    *,
    presets: Sequence[Mapping[str, Any]] = (),
) -> RunView:
    """装配一格实验的隔离视图：数据故障层 + 本体轴（O0/O1）+ 预置题面，Harness 轴由调用方的资产树表达。

    返回的 ``store`` 才是一次运行的实际数据面：调用方要用**这一层的 store** 构造 Harness，
    否则轴取值与预置故障都只停在视图上、进不了内核。
    """
    axis = str(((case.get("axes") or {}).get(f"axis_{cell}") or {}).get("ontology") or "O0")
    ontology = dict((case.get("ontology_views") or {}).get(axis) or {})
    snapshot = store if isinstance(store, DataFaultStore) else DataFaultStore(store)
    overlaid = OntologyOverlayStore(
        snapshot,
        constraint=ontology.get("constraint"),
        aliases=ontology.get("aliases") or (),
        mappings=ontology.get("mappings") or (),
        constraints=ontology.get("constraints") or (),
        drop_concepts=ontology.get("drop_concepts") or (),
        hard_rules=ontology.get("hard_rules") or {},
    )
    view = PresetScriptStore(overlaid, presets)
    return RunView(
        store=view,
        assets=assets,
        injected={
            "kind": "cell_axis",
            "cell": cell,
            "ontology": axis,
            "constraint": dict(ontology.get("constraint") or {}) or None,
            "aliases": [str(row.get("concept_id")) for row in ontology.get("aliases") or []],
        },
    )


def data_fault(store: Any) -> DataFaultStore | None:
    """从格视图里找到数据故障层（视图链是按 (cell, seed) 复用的，逐题装载故障时要拿到它）。"""
    seen: set[int] = set()
    node = store
    while node is not None and id(node) not in seen:
        if isinstance(node, DataFaultStore):
            return node
        seen.add(id(node))
        node = getattr(node, "base", None)
    return None


def apply_data_fault(store: Any, question: Mapping[str, Any], *, cell: str, seed: int) -> dict[str, Any]:
    """装载该 ``(question, cell, seed)`` 声明的陈旧读数，返回生效摘要（无声明则清空）。

    数据面故障与题面脚本故障共用案例的 ``faults`` 声明：带 ``stale`` 的那条走这里，
    其余走 :func:`matrix.fault_steps` 的脚本改写。
    """
    layer = data_fault(store)
    payload: dict[str, Any] = {}
    matched: list[str] = []
    for fault in question.get("faults") or []:
        stale = fault.get("stale")
        if not stale:
            continue
        kind = str(fault.get("kind") or "")
        if kind not in DEVIATION_KINDS:
            raise ValueError(f"预置故障类型未登记: {kind}")
        cells = [str(item) for item in fault.get("cells") or CELLS]
        seeds = fault.get("seeds") or []
        if cell not in cells or (seeds and str(seeds) != "all" and seed not in {int(item) for item in seeds}):
            continue
        for target in ("contract", "headcount"):
            if stale.get(target):
                payload[target] = dict(stale[target])
        matched.append(kind)
    if layer is not None:
        layer.set_stale(payload)
    return {"applied": bool(payload), "kinds": matched, "fields": {key: sorted(value) for key, value in payload.items()}}


def apply_intervention(view: RunView, intervention: Mapping[str, Any]) -> RunView:
    """在已装配的格视图上施加一次 Oracle 干预，返回新视图与注入留痕。

    ``intervention`` 形如 ``{id, operator, injected: {...}}``；``operator`` 必须是
    §4.4 六类之一，否则拒绝——不存在「顺手加个第七种注入」的通道。
    """
    operator = str(intervention.get("operator") or "")
    known = ORACLE_BY_ID.get(str(intervention.get("id") or ""))
    if known is None or known["operator"] != operator:
        raise ValueError(f"未登记的 Oracle 算子: {operator or intervention.get('id')}")
    payload = dict(intervention.get("injected") or {})

    if operator == "Oracle Ontology":
        overlaid = OntologyOverlayStore(
            _unwrap(view.store),
            constraint=payload.get("constraint"),
            aliases=payload.get("aliases") or (),
            mappings=payload.get("mappings") or (),
            constraints=payload.get("constraints") or (),
            drop_concepts=payload.get("drop_concepts") or (),
            hard_rules=payload.get("hard_rules") or {},
        )
        return _reattach(view, overlaid, payload, operator)

    if operator == "Oracle Tool Result":
        overlaid = ToolResultOverlayStore(
            _unwrap(view.store),
            contract=payload.get("contract") or {},
            headcount=payload.get("headcount") or {},
        )
        return _reattach(view, overlaid, payload, operator)

    component, patch = intervention_patch(operator, payload)
    if not component:
        # Oracle Plan：计划初始化/HintBlock 注入走规划组件的提示与任务模板。
        component = _PLAN_HINT_COMPONENT
        patch = {"hint": payload.get("hint", ""), "oracle_tasks": payload.get("tasks") or []}
    if view.assets is None:
        raise ValueError("Oracle 策略干预需要已装配的资产树")
    # 接缝上的装配先预检一次：越界的策略取值在这里就点名拒绝，而不是留到内核装配抛异常，
    # 让一条本来有效的探针看起来像"注入没有生效"。
    current = document_of(view.assets, component)
    reason = policy_feasibility(component, {**(current.body if current else {}), **patch})
    if reason:
        raise InvalidMatrix(f"Oracle 干预 {intervention.get('id')} 被拒绝：{reason}")
    return RunView(
        store=view.store,
        assets=policy_variant(view.assets, component, patch),
        injected={**view.injected, "intervention": {"operator": operator, "component": component, "patch": _digest(patch)}},
    )


def _unwrap(store: Any) -> Any:
    """剥掉预置题面视图，拿到本体适配器可继续包裹的底层（含迭代 6 的快照绑定层）。"""
    return getattr(store, "base", store) if isinstance(store, PresetScriptStore) else store


def _reattach(view: RunView, overlaid: Any, payload: Mapping[str, Any], operator: str) -> RunView:
    presets = list(getattr(view.store, "presets", {}).values())
    attached = PresetScriptStore(overlaid, presets)
    for question_id, script in getattr(view.store, "_overrides", {}).items():
        attached.override_script(question_id, script)
    return RunView(
        store=attached,
        assets=view.assets,
        injected={**view.injected, "intervention": {"operator": operator, "injected": _digest(payload)}},
    )


def _digest(payload: Mapping[str, Any]) -> dict[str, Any]:
    """注入内容摘要：只留结构与键名，不把标准答案原文抄进投影。"""
    out: dict[str, Any] = {}
    for key, value in payload.items():
        if isinstance(value, (str, int, float, bool)) or value is None:
            out[key] = value
        elif isinstance(value, Mapping):
            out[key] = {"keys": sorted(str(name) for name in value)}
        elif isinstance(value, Sequence):
            out[key] = {"length": len(value)}
    return out


def document_of(assets: HarnessAssets | None, component: str) -> PolicyDocument | None:
    return None if assets is None else assets.policies.get(component)


__all__ = [
    "CONTEXT_ORACLE_PATCH",
    "DataFaultStore",
    "OntologyOverlayStore",
    "PresetScriptStore",
    "RETRIEVAL_ORACLE_PATCH",
    "RunView",
    "ToolResultOverlayStore",
    "VERIFICATION_ORACLE_PATCH",
    "apply_data_fault",
    "apply_intervention",
    "data_fault",
    "build_cell_view",
    "document_of",
    "intervention_patch",
    "policy_feasibility",
    "policy_variant",
]
