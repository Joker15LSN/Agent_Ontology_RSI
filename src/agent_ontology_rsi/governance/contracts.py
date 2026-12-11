"""迭代 4 · 治理面的单点契约：工单状态机、11 项 DSL、授权判定与失败语义。

调用方（HTTP 面、离线引擎、CLI、验收）必须知道的一切都在本模块：状态枚举与
合法转换表（规格 §2.3 的八阶段事务状态机）、每个 Patch 操作的强类型模式、
`allowed_actions` 这一唯一的授权入口，以及与 HTTP 状态一一对应的失败类型。
规则收敛在此处一份实现，路由与引擎只是它的两个消费者——这正是 codebase-design
里"深模块"的含义：小接口（三个查询 + 一个决策 + 一组转换事实）后面压着完整
的治理语义，任何第二处复述都会在 governance-verify 的对拍中现形。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal, Sequence

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator

# --------------------------------------------------------------------------- #
# 状态机（规格 §2.3）
# --------------------------------------------------------------------------- #

IssueState = Literal[
    "DETECTED",
    "EVIDENCE_COLLECTED",
    "GAP_ANALYZED",
    "PATCH_PROPOSED",
    "VALIDATED",
    "IMPACT_ANALYZED",
    "GATED",
    "PENDING_APPROVAL",
    "PUBLISHED",
    "REJECTED",
    "INCOMPLETE",
    "ROLLED_BACK",
]

ISSUE_STATES: tuple[str, ...] = (
    "DETECTED",
    "EVIDENCE_COLLECTED",
    "GAP_ANALYZED",
    "PATCH_PROPOSED",
    "VALIDATED",
    "IMPACT_ANALYZED",
    "GATED",
    "PENDING_APPROVAL",
    "PUBLISHED",
    "REJECTED",
    "INCOMPLETE",
    "ROLLED_BACK",
)

# 检测 → 证据 → 差距 → Patch → 校验 → 影响面 → 门控，是 §2.3 的七个推进阶段；
# 第八阶段按治理等级分叉为自动发布或待审批。人工决策只可能发生在 PENDING_APPROVAL。
PIPELINE_STAGES: tuple[str, ...] = (
    "DETECTED",
    "EVIDENCE_COLLECTED",
    "GAP_ANALYZED",
    "PATCH_PROPOSED",
    "VALIDATED",
    "IMPACT_ANALYZED",
    "GATED",
)

TERMINAL_STATES: frozenset[str] = frozenset({"PUBLISHED", "REJECTED", "INCOMPLETE", "ROLLED_BACK"})


@dataclass(frozen=True)
class Transition:
    """一条合法转换，`kind` 区分自动推进（flow）与人工决策（decision）。"""

    to: str
    kind: Literal["flow", "decision", "retry", "exhaust", "rollback"] = "flow"
    note: str = ""


LEGAL_TRANSITIONS: dict[str, tuple[Transition, ...]] = {
    "DETECTED": (Transition("EVIDENCE_COLLECTED", note="证据收集：权威文档检索 + 只读探针"),),
    "EVIDENCE_COLLECTED": (Transition("GAP_ANALYZED", note="对比现有本体与证据，产出语义差距"),),
    "GAP_ANALYZED": (Transition("PATCH_PROPOSED", note="生成结构化 Patch DSL，禁止直接产出 SQL"),),
    "PATCH_PROPOSED": (
        Transition("VALIDATED", note="确定性一致性校验通过（PG 约束 + Pydantic + 可选 pySHACL）"),
        Transition("GAP_ANALYZED", kind="retry", note="校验失败且预算内：回到差距分析重试"),
        Transition("INCOMPLETE", kind="exhaust", note="校验失败且预算耗尽：事务终止并回滚候选"),
    ),
    "VALIDATED": (Transition("IMPACT_ANALYZED", note="1–3 跳防环血缘影响面分析"),),
    "IMPACT_ANALYZED": (
        Transition("GATED", note="四层评估门控通过（L1 结构 / L2 事实 / L3 召回 / L4 端到端）"),
        Transition("GAP_ANALYZED", kind="retry", note="门控未达标且预算内：重新生成 Patch"),
        Transition("INCOMPLETE", kind="exhaust", note="门控未达标且预算耗尽：事务终止并回滚候选"),
    ),
    "GATED": (
        Transition("PENDING_APPROVAL", note="Accept 且含 L2/L3 变更"),
        Transition("PUBLISHED", note="Accept 且仅 L1 变更：自动进入候选发布流程"),
    ),
    "PENDING_APPROVAL": (
        Transition("PUBLISHED", kind="decision", note="业务/数据负责人签批通过"),
        Transition("REJECTED", kind="decision", note="审批驳回（反馈记录进审计）"),
    ),
    "PUBLISHED": (Transition("ROLLED_BACK", kind="rollback", note="线上异常触发回滚（运行时切换归 D06）"),),
    "REJECTED": (),
    "INCOMPLETE": (),
    "ROLLED_BACK": (),
}


def may_transition(current: str, target: str) -> bool:
    return any(item.to == target for item in LEGAL_TRANSITIONS.get(current, ()))


# --------------------------------------------------------------------------- #
# 治理等级与事件来源
# --------------------------------------------------------------------------- #

Tier = Literal["L1", "L2", "L3"]
TIERS: tuple[str, ...] = ("L1", "L2", "L3")

#: 对外枚举 L1/L2/L3 与本体行内 L1_ADAPTIVE/… 的唯一映射。
TIER_TO_TRACK_TIER = {
    "L1": "L1_ADAPTIVE",
    "L2": "L2_CONTROLLED",
    "L3": "L3_AUTHORITATIVE",
}
TRACK_TIER_TO_TIER = {value: key for key, value in TIER_TO_TRACK_TIER.items()}

#: L1 由自适应来源生成；L2/L3 属权威来源通道（权威覆盖保护据此判定）。
TIER_TO_SOURCE_TRACK = {"L1": "adaptive", "L2": "authoritative", "L3": "authoritative"}

IssueSource = Literal[
    "workload_cold_start",
    "trace_cluster",
    "user_correction",
    "schema_drift",
    "authoritative_release",
    "manual",
]
ISSUE_SOURCES: tuple[str, ...] = (
    "workload_cold_start",
    "trace_cluster",
    "user_correction",
    "schema_drift",
    "authoritative_release",
    "manual",
)

#: 评估层级 L1–L4 与治理等级 L1–L3 是两套枚举，呈现上必须分开（§2.3-4）。
EvaluationLevel = Literal["L1", "L2", "L3", "L4"]

# --------------------------------------------------------------------------- #
# 11 项强类型 Patch DSL（规格 §2.3-2）
# --------------------------------------------------------------------------- #

PATCH_OPS: tuple[str, ...] = (
    "ADD_CONCEPT",
    "ADD_ALIAS",
    "ADD_PROPERTY",
    "ADD_RELATION",
    "UPDATE_MAPPING",
    "UPDATE_RULE",
    "DEPRECATE_CONCEPT",
    "MERGE_CONCEPT",
    "SPLIT_CONCEPT",
    "UPDATE_SCHEMA",
    "ATTACH_EVIDENCE",
)

_ID_PATTERN = re.compile(r"^[A-Za-z0-9_:.\-]{1,120}$")
_ENTITY_KINDS = ("business_object", "business_attribute", "business_metric", "domain_concept")
_RELATION_TYPES = ("association", "hierarchy", "composition", "equivalence", "derivation")
_GRAINS = ("daily", "monthly", "quarterly", "yearly", "snapshot", "event")
_CONSTRAINT_TYPES = ("metric_caliber", "filter_predicate", "time_grain", "org_scope", "permission_boundary")
_EVIDENCE_TYPES = ("sql_probe", "metric_api_probe", "authoritative_doc", "verified_trajectory")


class _Op(BaseModel):
    """每个操作共同的接口面：判别标签、人类可读摘要、严格模式。"""

    model_config = ConfigDict(extra="forbid")

    op: str
    summary: str = Field(min_length=1, max_length=300)

    @field_validator("summary")
    @classmethod
    def _summary_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("summary 不能为空白")
        return value.strip()


def _identifier(value: str, *, name: str) -> str:
    if not _ID_PATTERN.match(value):
        raise ValueError(f"{name} 只允许字母/数字/_-:. 且不超过 120 字符：{value!r}")
    return value


class AddConcept(_Op):
    op: Literal["ADD_CONCEPT"]
    concept_id: str
    name: str = Field(min_length=1, max_length=120)
    entity_kind: Literal[
        "business_object", "business_attribute", "business_metric", "domain_concept"
    ]
    domain: str
    description: str = ""
    aliases: list[str] = Field(default_factory=list)
    governance_tier: Literal["L1", "L2", "L3"] = "L1"
    owner_role: str = ""

    @field_validator("concept_id")
    @classmethod
    def _cid(cls, value: str) -> str:
        return _identifier(value, name="concept_id")


class AddAlias(_Op):
    op: Literal["ADD_ALIAS"]
    concept_id: str
    aliases: list[str] = Field(min_length=1, max_length=12)

    @field_validator("concept_id")
    @classmethod
    def _cid(cls, value: str) -> str:
        return _identifier(value, name="concept_id")

    @field_validator("aliases")
    @classmethod
    def _alias_texts(cls, value: list[str]) -> list[str]:
        cleaned = [item.strip() for item in value]
        if any(not item or len(item) > 80 for item in cleaned):
            raise ValueError("alias 需为 1–80 个非空白字符")
        return sorted(set(cleaned))


class AddProperty(_Op):
    op: Literal["ADD_PROPERTY"]
    concept_id: str
    property_name: str = Field(min_length=1, max_length=80)
    property_type: Literal["string", "numeric", "date", "boolean", "enum"]
    unit: str = ""
    enum_values: list[str] = Field(default_factory=list)
    description: str = ""

    @field_validator("concept_id")
    @classmethod
    def _cid(cls, value: str) -> str:
        return _identifier(value, name="concept_id")


class AddRelation(_Op):
    op: Literal["ADD_RELATION"]
    relation_id: str
    source_id: str
    target_id: str
    relation_type: Literal["association", "hierarchy", "composition", "equivalence", "derivation"]
    label: str = Field(min_length=1, max_length=120)
    evidence_ids: list[str] = Field(default_factory=list)

    @field_validator("relation_id", "source_id", "target_id")
    @classmethod
    def _ids(cls, value: str) -> str:
        return _identifier(value, name="relation id")


class UpdateMapping(_Op):
    op: Literal["UPDATE_MAPPING"]
    mapping_id: str
    set: dict[str, Any] = Field(default_factory=dict)

    @field_validator("mapping_id")
    @classmethod
    def _mid(cls, value: str) -> str:
        return _identifier(value, name="mapping_id")

    @field_validator("set")
    @classmethod
    def _allowed_keys(cls, value: dict[str, Any]) -> dict[str, Any]:
        allowed = {"physical_ref", "aggregation_expr", "grain", "priority"}
        unknown = sorted(set(value) - allowed)
        if unknown or not value:
            raise ValueError(f"UPDATE_MAPPING 仅支持 {sorted(allowed)} 的非空子集，收到未知键 {unknown}")
        if "grain" in value and value["grain"] not in _GRAINS:
            raise ValueError(f"grain 非法：{value['grain']!r}")
        if "priority" in value and not isinstance(value["priority"], int):
            raise ValueError("priority 必须是整数")
        return value


class UpdateRule(_Op):
    op: Literal["UPDATE_RULE"]
    constraint_id: str
    set: dict[str, Any] = Field(default_factory=dict)

    @field_validator("constraint_id")
    @classmethod
    def _rid(cls, value: str) -> str:
        return _identifier(value, name="constraint_id")

    @field_validator("set")
    @classmethod
    def _allowed_keys(cls, value: dict[str, Any]) -> dict[str, Any]:
        allowed = {"natural_language_rule", "executable_predicate", "constraint_type", "severity", "priority"}
        unknown = sorted(set(value) - allowed)
        if unknown or not value:
            raise ValueError(f"UPDATE_RULE 仅支持 {sorted(allowed)} 的非空子集，收到未知键 {unknown}")
        if "constraint_type" in value and value["constraint_type"] not in _CONSTRAINT_TYPES:
            raise ValueError(f"constraint_type 非法：{value['constraint_type']!r}")
        if "severity" in value and value["severity"] not in ("HARD_INVARIANT", "SOFT_GUIDANCE"):
            raise ValueError(f"severity 非法：{value['severity']!r}")
        return value


class DeprecateConcept(_Op):
    op: Literal["DEPRECATE_CONCEPT"]
    concept_id: str
    valid_to: str  # ISO-8601，闭开区间右端：业务失效时刻

    @field_validator("concept_id")
    @classmethod
    def _cid(cls, value: str) -> str:
        return _identifier(value, name="concept_id")

    @field_validator("valid_to")
    @classmethod
    def _instant(cls, value: str) -> str:
        moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if moment.tzinfo is None:
            raise ValueError("valid_to 必须带时区偏移")
        return moment.astimezone().isoformat()


class MergeConcept(_Op):
    op: Literal["MERGE_CONCEPT"]
    from_id: str
    into_id: str

    @field_validator("from_id", "into_id")
    @classmethod
    def _ids(cls, value: str) -> str:
        return _identifier(value, name="concept id")


class SplitConcept(_Op):
    op: Literal["SPLIT_CONCEPT"]
    from_id: str
    into: list[dict[str, str]] = Field(min_length=2, max_length=6)
    redirects: list[dict[str, str]] = Field(default_factory=list)

    @field_validator("from_id")
    @classmethod
    def _fid(cls, value: str) -> str:
        return _identifier(value, name="from_id")

    @field_validator("into")
    @classmethod
    def _into_shape(cls, value: list[dict[str, str]]) -> list[dict[str, str]]:
        seen: set[str] = set()
        for item in value:
            if set(item) != {"concept_id", "name"} or not _ID_PATTERN.match(item.get("concept_id", "?")):
                raise ValueError("into 每项必须是 {concept_id, name}")
            if item["concept_id"] in seen:
                raise ValueError(f"into 中重复概念 {item['concept_id']}")
            seen.add(item["concept_id"])
        return value

    @field_validator("redirects")
    @classmethod
    def _redirect_shape(cls, value: list[dict[str, str]]) -> list[dict[str, str]]:
        for item in value:
            if set(item) != {"relation_id", "to"} or not _ID_PATTERN.match(item.get("to", "?")):
                raise ValueError("redirects 每项必须是 {relation_id, to}")
        return value


class UpdateSchema(_Op):
    """登记数据源 DDL／枚举漂移事实：只落受控元数据，不接收任何 SQL 文本。"""

    op: Literal["UPDATE_SCHEMA"]
    mapping_id: str
    added_columns: list[str] = Field(default_factory=list)
    removed_columns: list[str] = Field(default_factory=list)
    enum_changes: list[dict[str, list[str]]] = Field(default_factory=list)

    @field_validator("mapping_id")
    @classmethod
    def _mid(cls, value: str) -> str:
        return _identifier(value, name="mapping_id")

    @field_validator("added_columns", "removed_columns")
    @classmethod
    def _columns(cls, value: list[str]) -> list[str]:
        for item in value:
            if not re.match(r"^[a-z_][a-z0-9_]{0,62}$", item):
                raise ValueError(f"列名非法（只允许小写下划线标识符）：{item!r}")
        return value

    @field_validator("enum_changes")
    @classmethod
    def _enums(cls, value: list[dict[str, list[str]]]) -> list[dict[str, list[str]]]:
        for item in value:
            if len(item) != 1:
                raise ValueError("enum_changes 每项必须是单键 {column: [枚举值…]}")
            column, values = next(iter(item.items()))
            if not re.match(r"^[a-z_][a-z0-9_]{0,62}$", column):
                raise ValueError(f"枚举列名非法：{column!r}")
            if not values or any(not re.match(r"^[A-Za-z0-9_\-]{1,60}$", v) for v in values):
                raise ValueError("枚举值需为非空的安全标识串")
        return value


class AttachEvidence(_Op):
    op: Literal["ATTACH_EVIDENCE"]
    evidence_id: str
    target_ids: list[str] = Field(min_length=1, max_length=12)
    evidence_type: Literal["sql_probe", "metric_api_probe", "authoritative_doc", "verified_trajectory"]
    title: str = Field(min_length=1, max_length=120)
    description: str = ""
    source_uri: str = ""
    observed_sample: dict[str, JsonValue] | None = None
    ttl_days: int = Field(default=30, ge=1, le=3650)

    @field_validator("evidence_id", "target_ids")
    @classmethod
    def _ids(cls, value: str | list[str]) -> str | list[str]:
        items = [value] if isinstance(value, str) else value
        for item in items:
            _identifier(item, name="evidence/target id")
        return value


PATCH_OPERATIONS: dict[str, type[_Op]] = {
    "ADD_CONCEPT": AddConcept,
    "ADD_ALIAS": AddAlias,
    "ADD_PROPERTY": AddProperty,
    "ADD_RELATION": AddRelation,
    "UPDATE_MAPPING": UpdateMapping,
    "UPDATE_RULE": UpdateRule,
    "DEPRECATE_CONCEPT": DeprecateConcept,
    "MERGE_CONCEPT": MergeConcept,
    "SPLIT_CONCEPT": SplitConcept,
    "UPDATE_SCHEMA": UpdateSchema,
    "ATTACH_EVIDENCE": AttachEvidence,
}


def parse_patch(raw: Sequence[dict[str, Any]]) -> list[_Op]:
    """把一段 JSON Patch DSL 解析为强类型操作列表；任何越界输入都是 422。

    LLM／进化服务只能产出这份 DSL——SQL、Cypher 或自由文本在模式层就没有落点
    （`extra="forbid"` + 每键白名单 + 标识符正则），这是"禁止直接生成 SQL"的工程化表达。
    """
    from pydantic import TypeAdapter

    if len(raw) > 24:
        raise InvalidPatch(f"单段 Patch 最多 24 项操作，收到 {len(raw)} 项——请拆分为多个候选事务")
    operations: list[_Op] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise InvalidPatch(f"patch[{index}] 必须是对象")
        name = item.get("op")
        model = PATCH_OPERATIONS.get(name) if isinstance(name, str) else None
        if model is None:
            raise InvalidPatch(f"patch[{index}] 的操作 {name!r} 不在 11 项 DSL 白名单内")
        try:
            operations.append(TypeAdapter(model).validate_python(item))
        except Exception as error:  # pydantic ValidationError → 契约级 422
            raise InvalidPatch(f"patch[{index}] ({name}) 不符合 DSL 模式：{error}") from error
    return operations


# --------------------------------------------------------------------------- #
# 可证伪预测契约（AHE 风格，必填）
# --------------------------------------------------------------------------- #


class ExpectedImprovement(BaseModel):
    """一条可证伪预测：门控用固定 harness 复验实测差值是否 ≥ min_delta_pp。"""

    model_config = ConfigDict(extra="forbid")

    metric: Literal["entity_recall@5", "constraint_recall", "subgraph_f1", "task_pass_rate", "stale_evidence_fixed"]
    baseline: float = Field(ge=0.0, le=1.0)
    target: float = Field(ge=0.0, le=1.0)
    min_delta_pp: float = Field(ge=0.0, le=100.0)
    note: str = ""

    @field_validator("target")
    @classmethod
    def _target_above(cls, value: float, info: Any) -> float:
        baseline = info.data.get("baseline")
        if baseline is not None and value < baseline:
            raise ValueError("target 不得低于 baseline")
        return value


# --------------------------------------------------------------------------- #
# 授权：状态 × 身份 × 等级 × Owner 绑定的唯一判定
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class GovernanceGrant:
    """一个 Demo 角色在治理面的全部权限；与本体读取授权同样只从验签身份推导。"""

    tenant_id: str
    domains: tuple[str, ...]
    read: bool = True
    decide_tiers: tuple[str, ...] = ()
    owner_bindings: tuple[str, ...] = ()
    label: str = ""


Decision = Literal["approve", "reject"]


@dataclass
class IssueRecord:
    """账本读出的一条工单（接口视角）：状态机与授权判定只消费这个形状。"""

    id: str
    tenant_id: str
    domain: str
    title: str
    reason: str
    source: str
    state: str
    tier: str
    revision: int
    updated_at: datetime
    created_at: datetime
    budget: int = 2
    attempts: int = 0
    owner_binding: str = ""
    candidate_ver: str = ""
    base_version: str = ""
    patch: list[dict[str, Any]] = field(default_factory=list)
    evidence_refs: list[str] = field(default_factory=list)
    evidence: list[dict[str, Any]] = field(default_factory=list)
    expected_improvements: list[dict[str, Any]] = field(default_factory=list)
    transitions: list[dict[str, Any]] = field(default_factory=list)
    impact: list[dict[str, Any]] = field(default_factory=list)
    evaluation: list[dict[str, Any]] = field(default_factory=list)
    approval: dict[str, Any] | None = None


def may_read(grant: GovernanceGrant, issue: IssueRecord) -> bool:
    """跨租户工单与不可见域工单都是"读不到"（404），不是"无权"（403）。"""
    return grant.read and grant.tenant_id == issue.tenant_id and issue.domain in grant.domains


def may_decide(grant: GovernanceGrant, issue: IssueRecord, decision: str) -> bool:
    if decision not in ("approve", "reject"):
        return False
    if issue.state != "PENDING_APPROVAL" or not grant.decide_tiers:
        return False
    if issue.tier not in grant.decide_tiers:
        return False
    if grant.tenant_id != issue.tenant_id or issue.domain not in grant.domains:
        return False
    if issue.tier == "L3" and issue.owner_binding not in grant.owner_bindings:
        return False
    return True


def allowed_actions(grant: GovernanceGrant | None, issue: IssueRecord) -> list[str]:
    """服务端签发的 allowed_actions：页面只展示这里给出的动作。"""
    if grant is None:
        return []
    actions = [action for action in ("approve", "reject") if may_decide(grant, issue, action)]
    return actions


# --------------------------------------------------------------------------- #
# 响应形态（共同 HTTP 契约）
# --------------------------------------------------------------------------- #


class IssueSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    title: str
    domain: str
    source: str
    state: IssueState
    governance_tier: Tier
    updated_at: str
    revision: int


class TransitionRow(BaseModel):
    model_config = ConfigDict(extra="allow")

    state: str
    at: str
    actor: str
    reason: str


class CandidateView(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    base_version: str
    version: str
    patch: list[dict[str, Any]]
    evidence: list[dict[str, Any]]
    impact: list[dict[str, Any]]
    evaluation: list[dict[str, Any]]
    expected_improvements: list[dict[str, Any]]
    approval: dict[str, Any] | None = None


class IssueDetail(IssueSummary):
    reason: str
    transitions: list[TransitionRow]
    allowed_actions: list[Decision]
    candidate: CandidateView | None


class IssueQueue(BaseModel):
    issues: list[IssueSummary]


class DecisionRequest(BaseModel):
    """POST /api/governance/issues/{id}/decision 的请求体；身份字段一律拒收。"""

    model_config = ConfigDict(extra="forbid")

    decision: Decision
    reason: str = Field(min_length=1, max_length=500)
    expected_revision: int = Field(ge=0)

    @field_validator("reason")
    @classmethod
    def _reason_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("reason 不能为空白")
        return value.strip()


# --------------------------------------------------------------------------- #
# 失败语义 → HTTP 状态
# --------------------------------------------------------------------------- #


class GovernanceFailure(Exception):
    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class DecisionForbidden(GovernanceFailure):
    """已知资源，但当前身份对该动作没有权限（HTTP 403）。"""

    status = 403


class IssueUnavailable(GovernanceFailure):
    """未知、跨租户或域外工单：统一 404，不泄露工单是否存在。"""

    status = 404


class RevisionConflict(GovernanceFailure):
    """状态/版本冲突（含幂等键复用冲突）：客户端应刷新详情（HTTP 409）。"""

    status = 409


class IllegalTransition(GovernanceFailure):
    """不在 §2.3 状态机合法转换表内的推进（引擎防御，HTTP 侧同样呈现 409）。"""

    status = 409


class InvalidPatch(GovernanceFailure):
    """契约输入无效：DSL 越界、幂等键缺失、评估输入畸形（HTTP 422）。"""

    status = 422


class GuardViolation(GovernanceFailure):
    """确定性校验拦截：候选事务必须整体回滚，绝不部分落库。"""

    status = 422

    def __init__(self, detail: str, *, code: str = "GUARD") -> None:
        super().__init__(detail)
        self.code = code


def iso(moment: datetime) -> str:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat()
