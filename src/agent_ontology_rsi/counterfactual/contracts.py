"""迭代 7 双层归因与配对反事实评测的单一契约模块：运行状态机、四格与七层常量、
失败→HTTP 状态码映射与响应结构。

与 ``evolution_center/contracts.py``、``governance/contracts.py`` 同构——状态机、
判定阈值和状态码映射只写在这里，HTTP 面与两条账本适配器（内存 / PostgreSQL）消费
同一份规则，验收从任一侧都能逐条复算。

三条不可让渡的界面约束（§4.2–§4.4 + 任务单）：

* **页面只提交 ``case_id``**：标准答案、Oracle 指令、阈值与门控结果在请求模型里没有
  落点（``extra="forbid"`` → 422），执行与写结果只发生在离线一次性入口；
* **盲测标签与实况轨迹不进投影**：本模块的响应模型只承载聚合与允许公开的引用；
* **四格证据只在完整时可读**：``completed`` 之外的运行返回空值加可读解释，而不是半成品
  矩阵——缺配对、截断、重复键、跨格锚点漂移一律拒绝出具门控报告。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, JsonValue

# --------------------------------------------------------------------------- #
# 运行状态机（离线引擎推进；HTTP 面只读，POST 只排入 queued）
# --------------------------------------------------------------------------- #

RUN_STATES = (
    "queued",      # 已登记 case 进入受控队列，尚未开跑
    "running",     # 离线执行器已认领（带心跳），四格回放进行中
    "completed",   # 四格齐全且通过证据校验，统计与门控证据已落账
    "failed",      # 执行中断（装配/运行期异常），保留已观测片段与原因
    "blocked",     # 证据不自洽（缺配对/截断/重复键/锚点漂移），拒绝出具报告
)
RUN_TERMINAL = ("completed", "failed", "blocked")

RUN_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "queued": ("running", "blocked"),
    "running": ("completed", "failed", "blocked"),
    "completed": (),
    "failed": ("queued",),
    "blocked": (),
}


def may_run_transition(current: str, to: str) -> bool:
    return to in RUN_TRANSITIONS.get(current, ())


# --------------------------------------------------------------------------- #
# §4.3 的 2×2 反事实矩阵：A 基线 / B 仅本体 / C 仅 Harness / D 联合
# --------------------------------------------------------------------------- #

CELLS = ("A", "B", "C", "D")
# 每格的轴取值。H0 恒为**当前活跃稳定发布**的 harness，H1 为候选代 harness——
# 判定始终对线上活跃基线做，候选亲本只作为离线搜索记入 parent_metrics。
CELL_AXES: dict[str, dict[str, str]] = {
    "A": {"ontology": "O0", "harness": "H0", "meaning": "线上基线表现 S(O0,H0)"},
    "B": {"ontology": "O1", "harness": "H0", "meaning": "仅升级本体的独立效应 S(O1,H0)"},
    "C": {"ontology": "O0", "harness": "H1", "meaning": "仅升级框架的独立效应 S(O0,H1)"},
    "D": {"ontology": "O1", "harness": "H1", "meaning": "双层联合升级总效应 S(O1,H1)"},
}
# 基线轴的名字：绑定"当前活跃稳定发布"的正是这一轴，运行侧要按它决定要不要用现役发布行覆盖
# 种子里登记的版本值（见 :func:`matrix.cell_release`）。
BASELINE_HARNESS = "H0"
# 三项收益分量 + 总增益，全部以百分点表述（§4.3 的 Δ_O / Δ_H / Δ_OH / Δ_total）。
EFFECT_KEYS = ("ontology_pp", "harness_pp", "interaction_pp", "total_pp")

# 统计口径的固定记录项：CI 的单位与方法必须随数值一起交付，读者不必猜。
CI_UNIT = "percentage_points"
CI_METHOD = "paired_percentile_bootstrap"
MCNEMAR_METHOD = "mcnemar_exact_binomial"
BOOTSTRAP_RESAMPLES = 2000
SEED_REPLICAS = 3
# 效应分量与恒等式残差的登记精度：S(O,H) 是三种子均值，必然出现 1/3 这类循环小数，精度低于
# 6 位时"三个分量各自舍入再相加"就会造出 1e-4 pp 的假残差（见 statistics.decompose）。
EFFECT_DP = 6
IDENTITY_TOLERANCE = 1e-6
# §4.3 的冲突阈值：交互项 < −2 pp 阻断联合发布（与 D06 门控 max_negative_interaction 同口径）。
CONFLICT_BLOCK_PP = -2.0
# 单点归因准确率下限（验收口径：仅在 confirmed 样本上统计）。
ATTRIBUTION_MIN_ACCURACY = 0.85


# --------------------------------------------------------------------------- #
# §4.2 七层诊断树：按任务执行链路的因果先后顺序排查，允许多标签
# --------------------------------------------------------------------------- #

RCA_LAYERS: tuple[dict[str, str], ...] = (
    {
        "id": "R1",
        "order": "1",
        "question": "企业权威知识是否存在？",
        "label": "数据治理 / 知识空白",
        "route": "人工知识补录工单",
        "oracle": "",
    },
    {
        "id": "R2",
        "order": "2",
        "question": "Ontology 是否正确表达（Term/Mapping/Relation/Constraint）？",
        "label": "Ontology 缺陷",
        "route": "Ontology Evolver（含 L2/L3 治理审批）",
        "oracle": "Oracle Ontology",
    },
    {
        "id": "R3",
        "order": "3",
        "question": "Retriever 是否完整召回目标实体与关键子图？",
        "label": "Harness Retrieval 缺陷",
        "route": "Harness Evolver（检索与 Tool 描述）",
        "oracle": "Oracle Retrieval",
    },
    {
        "id": "R4",
        "order": "4",
        "question": "召回知识是否有效进入模型上下文且未被截断/淹没？",
        "label": "Harness Context 缺陷",
        "route": "Harness Evolver（上下文组织与规则置顶）",
        "oracle": "Oracle Context",
    },
    {
        "id": "R5",
        "order": "5",
        "question": "Planner/Team/Agent 是否遵守业务规则并合理规划？",
        "label": "Harness Planning/Team/Skill/Verification 缺陷",
        "route": "Harness Evolver",
        "oracle": "Oracle Plan",
    },
    {
        "id": "R6",
        "order": "6",
        "question": "工具调用与底层数据源返回结果是否准确？",
        "label": "Tool Execution / Data Platform 故障",
        "route": "工具容错优化或数仓告警",
        "oracle": "Oracle Tool Result",
    },
    {
        "id": "R7",
        "order": "7",
        "question": "以上皆通过——基座模型推理上限或用户意图歧义",
        "label": "模型上限 / 意图歧义",
        "route": "Clarification Policy / 强模型路由",
        "oracle": "Oracle Verification",
    },
)
RCA_LAYER_IDS = tuple(str(row["id"]) for row in RCA_LAYERS)
RCA_LAYER_BY_ID = {str(row["id"]): row for row in RCA_LAYERS}

# 归因结论的可信度分级。一次 Oracle 恢复只足以说明「该环节是充分改善点」，
# 不能单凭它断言唯一根因（§4.4 CAUTION），因此 confirmed 需要三重独立证据。
DIAGNOSIS_CONFIDENCES = ("confirmed", "probable", "suspected", "insufficient")
CONFIRM_MIN_RECOVERY_SEEDS = 2


# --------------------------------------------------------------------------- #
# §4.4 六类 Oracle Intervention：仅限隔离离线回放
# --------------------------------------------------------------------------- #

ORACLE_INTERVENTIONS: tuple[dict[str, str], ...] = (
    {
        "id": "oi-ontology",
        "operator": "Oracle Ontology",
        "seam": "MCP Server Mock 路由 / PG 候选快照",
        "replace": "注入专家验证的标准子图与规则",
        "hint": "本体内容缺失/错误，或检索映射链路异常",
        "layer": "R2",
    },
    {
        "id": "oi-retrieval",
        "operator": "Oracle Retrieval",
        "seam": "MiddlewareBase.on_acting（拦截 browse/resolve）",
        "replace": "直接返回标准关联子图与 Mapping",
        "hint": "Harness Retriever 召回/重排策略是瓶颈",
        "layer": "R3",
    },
    {
        "id": "oi-context",
        "operator": "Oracle Context",
        "seam": "MiddlewareBase.on_system_prompt / on_compress_context",
        "replace": "直接将完整规则与字段定义置顶注入上下文",
        "hint": "Context Builder 或压缩策略导致关键规则丢失",
        "layer": "R4",
    },
    {
        "id": "oi-plan",
        "operator": "Oracle Plan",
        "seam": "AgentState 计划初始化 / HintBlock 注入",
        "replace": "直接写入标准任务拆解与并行 DAG",
        "hint": "Planner 遗漏分析维度或依赖编排错误",
        "layer": "R5",
    },
    {
        "id": "oi-tool-result",
        "operator": "Oracle Tool Result",
        "seam": "MiddlewareBase.on_acting（拦截数据工具）",
        "replace": "注入经过验证的标准查询结果",
        "hint": "工具路由错误、SQL 生成错误或底层数据源异常",
        "layer": "R6",
    },
    {
        "id": "oi-verification",
        "operator": "Oracle Verification",
        "seam": "MiddlewareBase.on_reply（替换 Verifier）",
        "replace": "注入标准口径核验规则强制自检",
        "hint": "Verifier 规则缺失，未在回复前拦截口径错误",
        "layer": "R5",
    },
)
ORACLE_BY_ID = {str(row["id"]): row for row in ORACLE_INTERVENTIONS}
ORACLE_BY_OPERATOR = {str(row["operator"]): row for row in ORACLE_INTERVENTIONS}
# 干预只允许出现在离线链：HTTP 请求体与在线运行路径都没有它的落点。
OFFLINE_ONLY_OPERATORS = tuple(str(row["operator"]) for row in ORACLE_INTERVENTIONS)


# --------------------------------------------------------------------------- #
# 预置故障族（版本化 Demo，合成数据）
# --------------------------------------------------------------------------- #

PRESET_KINDS = ("ontology", "retrieval", "coupling")
DEVIATION_KINDS = ("caliber-drift", "browse-miss", "plan-gap", "tool-failure")


# --------------------------------------------------------------------------- #
# 响应结构（与前端工作台共享的同源接口）
# --------------------------------------------------------------------------- #


class CounterfactualRunRequest(BaseModel):
    """``POST /api/counterfactual/runs`` 的唯一合法入参：已登记的 ``case_id``。

    标准答案、Oracle 指令、评测配置、阈值与「代填门控结果」在这里没有字段——多给任何键即 422，
    服务端只按登记版本自行决定跑什么、怎么判。
    """

    model_config = ConfigDict(extra="forbid")

    case_id: str = Field(min_length=1, max_length=64)


class CaseSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    title: str
    domains: list[str] = Field(default_factory=list)
    can_run: bool = True


class CasesResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cases: list[CaseSummary] = Field(default_factory=list)


class RunSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    case_id: str
    status: str


class RunsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    runs: list[RunSummary] = Field(default_factory=list)


class MatrixCell(BaseModel):
    """一格反事实实验：轴取值 + 对齐要件 + 样本量与通过率。"""

    model_config = ConfigDict(extra="forbid")

    cell: str
    ontology: str
    harness: str
    model_version: str
    snapshot_version: str
    dataset_version: str
    evaluation_version: str = ""
    seeds: list[JsonValue] = Field(default_factory=list)
    question_count: int = 0
    sample_count: int = 0
    pass_rate: float = 0.0
    passed_samples: int = 0
    components: dict[str, JsonValue] = Field(default_factory=dict)
    release_bundle_id: str = ""


class EffectInterval(BaseModel):
    model_config = ConfigDict(extra="forbid")

    low_pp: float
    high_pp: float


class DiagnosisLayer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    layer: str
    label: str = ""
    question: str = ""
    route: str = ""
    weight: float = 0.0
    samples: list[str] = Field(default_factory=list)


class FirstDeviation(BaseModel):
    """首偏离留痕的公开形状：只到「哪一层、哪条轨迹、第几步」为止。

    ``extra="ignore"`` 是有意的：历史账本行里带着 ``declared``/``agrees``（盲测期望层），
    这一版把它们挡在结构之外——既不 500 掉旧数据，也不把它们投影出去。
    """

    model_config = ConfigDict(extra="ignore")

    question_id: str
    seed: int
    cell: str
    layer: str = ""
    trace_id: str | None = None
    event_index: int | None = None
    layers: list[str] = Field(default_factory=list)


class DiagnosisBlock(BaseModel):
    """§4.2 的多标签根因分布 + 首偏离留痕（可追溯到具体轨迹与步点）。"""

    model_config = ConfigDict(extra="forbid")

    primary_layer: str = ""
    confidence: str = "insufficient"
    layers: list[DiagnosisLayer] = Field(default_factory=list)
    samples: int = 0
    confirmed: int = 0
    attribution_accuracy: float | None = None
    first_deviations: list[FirstDeviation] = Field(default_factory=list)
    start_version: dict[str, JsonValue] = Field(default_factory=dict)
    notes: list[str] = Field(default_factory=list)


class InterventionRecord(BaseModel):
    """一次 Oracle 干预的完整留痕：算子、接缝、结果与获授权证据引用。"""

    model_config = ConfigDict(extra="forbid")

    id: str
    operator: str
    stage: str = ""
    seam: str = ""
    cell: str = ""
    injected: dict[str, JsonValue] = Field(default_factory=dict)
    recovered: bool | None = None
    recovery_seeds: list[JsonValue] = Field(default_factory=list)
    recovered_samples: list[str] = Field(default_factory=list)
    sufficient_improvement: bool | None = None
    sole_cause: bool = False
    layer: str = ""
    evidence: list[dict[str, JsonValue]] = Field(default_factory=list)
    result_note: str = ""


class GateBlock(BaseModel):
    """服务端联合发布结论；页面不得从示意数据自行推断放行。"""

    model_config = ConfigDict(extra="forbid")

    status: str = "not_run"
    joint_release_allowed: bool | None = None
    reasons: list[str] = Field(default_factory=list)
    thresholds_version: str = ""
    conflict_block_pp: float = CONFLICT_BLOCK_PP
    measured: dict[str, JsonValue] = Field(default_factory=dict)
    bound_to: dict[str, JsonValue] = Field(default_factory=dict)


class RunDetail(RunSummary):
    """``GET /api/counterfactual/runs/{run_id}``：摘要三字段 + 已生成的证据块。

    未完成时各块为空值，``notes`` 给出可读解释（哪一格缺证据、缺多少配对）。
    """

    model_config = ConfigDict(extra="forbid")

    preset_kind: str = ""
    domains: list[str] = Field(default_factory=list)
    aligned: dict[str, JsonValue] = Field(default_factory=dict)
    matrix: list[MatrixCell] = Field(default_factory=list)
    effects: dict[str, float] = Field(default_factory=dict)
    identity: dict[str, JsonValue] = Field(default_factory=dict)
    confidence_intervals: dict[str, EffectInterval] = Field(default_factory=dict)
    ci_method: dict[str, JsonValue] = Field(default_factory=dict)
    mcnemar: dict[str, JsonValue] | None = None
    diagnosis: DiagnosisBlock | None = None
    interventions: list[InterventionRecord] = Field(default_factory=list)
    gate: GateBlock = Field(default_factory=GateBlock)
    parent_metrics: dict[str, JsonValue] = Field(default_factory=dict)
    failures: list[dict[str, JsonValue]] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


# --------------------------------------------------------------------------- #
# 失败 → HTTP 状态码
# --------------------------------------------------------------------------- #


class CounterfactualFailure(Exception):
    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class CaseUnavailable(CounterfactualFailure):
    status = 404


class RunUnavailable(CounterfactualFailure):
    status = 404


class RunForbidden(CounterfactualFailure):
    status = 403


class RunConflict(CounterfactualFailure):
    """同一幂等键携带不同请求体（沿用迭代 6 发布面的 409 语义）。"""

    status = 409


class InvalidMatrix(CounterfactualFailure):
    """四格证据不自洽：缺配对、截断项目、重复键或跨格锚点漂移。"""

    status = 422


class LedgerUnavailable(CounterfactualFailure):
    status = 503


def projection_for(row: dict[str, Any]) -> RunDetail:
    """账本行 → 共享响应体。盲测标签/题干/标准答案在这里没有对应字段。"""
    detail = RunDetail(
        id=str(row["id"]),
        case_id=str(row.get("case_id") or ""),
        status=str(row.get("status") or "queued"),
        preset_kind=str(row.get("preset_kind") or ""),
        domains=list(row.get("domains") or []),
        aligned=dict(row.get("aligned") or {}),
        matrix=[MatrixCell.model_validate(cell) for cell in row.get("matrix") or []],
        effects={str(key): float(value) for key, value in (row.get("effects") or {}).items()},
        identity=dict(row.get("identity") or {}),
        confidence_intervals={
            str(key): EffectInterval.model_validate(value)
            for key, value in (row.get("confidence_intervals") or {}).items()
        },
        ci_method=dict(row.get("ci_method") or {}),
        mcnemar=dict(row["mcnemar"]) if row.get("mcnemar") else None,
        diagnosis=DiagnosisBlock.model_validate(row["diagnosis"]) if row.get("diagnosis") else None,
        interventions=[InterventionRecord.model_validate(item) for item in row.get("interventions") or []],
        gate=GateBlock.model_validate(row["gate"]) if row.get("gate") else GateBlock(),
        parent_metrics=dict(row.get("parent_metrics") or {}),
        failures=[dict(item) for item in row.get("failures") or []],
        notes=[str(note) for note in row.get("notes") or []],
    )
    return detail


def case_projection(row: dict[str, Any]) -> CaseSummary:
    return CaseSummary(
        id=str(row["id"]),
        title=str(row.get("title") or row["id"]),
        domains=list(row.get("domains") or []),
        can_run=bool(row.get("can_run", True)),
    )


__all__ = [
    "ATTRIBUTION_MIN_ACCURACY",
    "BASELINE_HARNESS",
    "BOOTSTRAP_RESAMPLES",
    "CELLS",
    "CELL_AXES",
    "CI_METHOD",
    "CI_UNIT",
    "CONFLICT_BLOCK_PP",
    "CONFIRM_MIN_RECOVERY_SEEDS",
    "DEVIATION_KINDS",
    "DIAGNOSIS_CONFIDENCES",
    "EFFECT_KEYS",
    "EFFECT_DP",
    "IDENTITY_TOLERANCE",
    "MCNEMAR_METHOD",
    "OFFLINE_ONLY_OPERATORS",
    "ORACLE_BY_ID",
    "ORACLE_BY_OPERATOR",
    "ORACLE_INTERVENTIONS",
    "PRESET_KINDS",
    "RCA_LAYER_BY_ID",
    "RCA_LAYER_IDS",
    "RCA_LAYERS",
    "RUN_STATES",
    "RUN_TERMINAL",
    "RUN_TRANSITIONS",
    "SEED_REPLICAS",
    "CaseSummary",
    "CaseUnavailable",
    "CasesResponse",
    "CounterfactualFailure",
    "DiagnosisBlock",
    "DiagnosisLayer",
    "EffectInterval",
    "FirstDeviation",
    "GateBlock",
    "InterventionRecord",
    "InvalidMatrix",
    "LedgerUnavailable",
    "MatrixCell",
    "RunConflict",
    "RunDetail",
    "RunForbidden",
    "RunSummary",
    "RunUnavailable",
    "CounterfactualRunRequest",
    "RunsResponse",
    "case_projection",
    "may_run_transition",
    "projection_for",
]
