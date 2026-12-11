from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StringConstraints

VersionId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
TraceId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{32}$")]
ScopeHash = Annotated[str, StringConstraints(pattern=r"^sha256:[0-9a-f]{64}$")]


class ReleaseBundle(BaseModel):
    """The immutable runtime versions selected when a session starts."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    release_bundle_id: VersionId
    ontology_version: VersionId
    harness_version: VersionId
    model_version: VersionId


class TraceEnvelope(ReleaseBundle):
    """Release versions and replay anchors as root span attributes."""

    model_config = ConfigDict(validate_by_name=True)

    trace_id: TraceId
    release_bundle_id: VersionId = Field(alias="enterprise.release_bundle_id")
    ontology_version: VersionId = Field(alias="enterprise.ontology_version")
    harness_version: VersionId = Field(alias="enterprise.harness_version")
    model_version: VersionId = Field(alias="enterprise.model_version")
    retrieval_index_version: VersionId = Field(alias="enterprise.retrieval_index_version")
    tool_registry_version: VersionId = Field(alias="enterprise.tool_registry_version")
    data_snapshot: VersionId = Field(alias="enterprise.data_snapshot")
    evaluation_version: VersionId = Field(alias="enterprise.evaluation_version")
    user_scope_hash: ScopeHash = Field(alias="enterprise.user_scope_hash")


class SemanticEventName(StrEnum):
    ONTOLOGY_BROWSE = "ontology.browse"
    ONTOLOGY_RESOLVE = "ontology.resolve"
    ONTOLOGY_RULE_APPLIED = "ontology.rule_applied"
    PLAN_CREATED = "agent.plan_created"
    PLAN_REVISED = "agent.plan_revised"
    TEAM_SPAWNED = "agent.team_spawned"
    TOOL_RETRY = "agent.tool_retry"
    RULE_VIOLATION = "evaluation.rule_violation"


# 迭代 5 的内核事件。规格 §5.1 的八个名称是冻结的评测覆盖面，评测与工作台仍只按那八个
# 计数；内核事件是固定内核自身留下的证据，单独成枚举，因此不会改写评测的覆盖分母。
class KernelEventName(StrEnum):
    ANSWER_BLOCKED = "harness.answer_blocked"
    ANSWER_VERIFIED = "harness.answer_verified"
    PERMISSION_NARROWED = "harness.permission_narrowed"


EventName = SemanticEventName | KernelEventName


class SemanticEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: EventName
    payload: dict[str, JsonValue]


# Technical spec §5.1: the core fields every payload of a semantic event must
# carry.  Events keep their additional fields, and a new key is only ever added
# here once the producers fill it in.
CORE_EVENT_FIELDS: dict[str, tuple[str, ...]] = {
    SemanticEventName.ONTOLOGY_BROWSE.value: ("query", "returned_ids"),
    SemanticEventName.ONTOLOGY_RESOLVE.value: (
        "concept_ids",
        "returned_mappings",
        "returned_constraints",
    ),
    SemanticEventName.ONTOLOGY_RULE_APPLIED.value: ("constraint_id", "applied"),
    SemanticEventName.PLAN_CREATED.value: (
        "plan_id",
        "plan_dag",
        "parallel_groups",
        "task_count",
        "revision",
    ),
    SemanticEventName.PLAN_REVISED.value: (
        "plan_id",
        "plan_dag",
        "parallel_groups",
        "revision",
        "revision_reason",
    ),
    SemanticEventName.TEAM_SPAWNED.value: (
        "team_id",
        "spawned_roles",
        "domains_covered",
        "policy_rule_id",
    ),
    SemanticEventName.TOOL_RETRY.value: (
        "tool_name",
        "error_type",
        "attempt_num",
        "param_diff",
    ),
    SemanticEventName.RULE_VIOLATION.value: (
        "check_id",
        "constraint_id",
        "auto_repaired",
    ),
    KernelEventName.ANSWER_BLOCKED.value: (
        "check_id",
        "constraint_id",
        "violations",
        "correction_round",
    ),
    KernelEventName.ANSWER_VERIFIED.value: ("check_id", "checks", "evidence", "correction_rounds"),
    KernelEventName.PERMISSION_NARROWED.value: (
        "member",
        "policy_rule_id",
        "denied_tools",
        "parent_scope_hash",
    ),
}


def missing_core_fields(name: str, payload: dict[str, JsonValue]) -> list[str]:
    """The §5.1 core fields this payload does not carry yet."""
    return [key for key in CORE_EVENT_FIELDS.get(name, ()) if key not in payload]


class Trajectory(BaseModel):
    model_config = ConfigDict(extra="forbid")

    envelope: TraceEnvelope
    events: list[SemanticEvent]


FrameName = Literal["started", "text_delta", "semantic_event", "done", "run_error"]
TERMINAL_FRAMES = frozenset({"done", "run_error"})


class RunFrame(BaseModel):
    """One streamed record of a run, serialized as a single SSE frame."""

    model_config = ConfigDict(extra="forbid")

    name: FrameName
    data: dict[str, JsonValue]


class DemoQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    prompt: str
    scenario: str
    demo_version: str
    release_bundle_id: str
    covers_events: list[str] = Field(default_factory=list)


class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question_id: str


class TrajectoryRecord(BaseModel):
    """What a finished run hands to the store, before contract validation.

    The provenance fields describe *who wrote the row* rather than what the trajectory contains:
    they are the only basis on which a later read decides whether this trace may be replayed, and
    on which the offline funnel keeps one tenant's runs out of another tenant's experience.  Each
    has a default so a caller that predates iteration 5 still describes a public, unattributed run.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    document: dict[str, JsonValue]
    question_id: str
    prompt: str
    answer: str
    status: Literal["succeeded", "failed"]
    model_mode: str
    demo_version: str
    duration_ms: int
    tenant: str = ""
    owner_subject: str = ""
    owner_role: str = ""
    owner_department: str = ""
    visibility: Literal["public", "department", "personal"] = "public"
    effective_domains: tuple[str, ...] = ()


class IngestResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    stored: bool
    trace_id: TraceId | None = None
    quarantine_id: int | None = None
    reason: str | None = None


class QuarantinedTrace(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: int
    trace_id: str | None
    reason: str
    created_at: str
    document: dict[str, JsonValue]


class SpooledObservation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: int
    trace_id: str | None
    attempts: int
    last_error: str | None
    created_at: str
    payload: dict[str, JsonValue]


# ---------------------------------------------------------------------------
# 迭代 2 · 评测回放：HTTP 契约的唯一来源
#
# ``EvaluationRun`` 是页面、SSE 帧与 CLI 报告共用的同一个形状；服务端只往
# ``summary`` 写授权聚合，盲测题干、oracle 与逐题结果不参与序列化。
# ---------------------------------------------------------------------------

EvaluationStatus = Literal["queued", "running", "succeeded", "failed"]
TERMINAL_EVALUATION_STATUSES = frozenset({"succeeded", "failed"})


class EvaluationProgress(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    completed: int = Field(ge=0)
    total: int = Field(ge=0)


class EvaluationVersions(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot: VersionId
    dataset: VersionId
    evaluation: VersionId
    model: VersionId


class FailureCluster(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    label: str
    count: int = Field(ge=0)


class EvaluationMetric(BaseModel):
    """One cell of the §5.4 eight-dimension matrix; ``value`` stays null if untested."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    dimension: str
    label: str
    value: float | None
    unit: str


class EvaluationSummary(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    pass_rate: float = Field(ge=0.0, le=1.0)
    duration_ms: int = Field(ge=0)
    pass_rate_stddev_pp: float | None = Field(default=None, ge=0.0)
    failure_clusters: list[FailureCluster] = Field(default_factory=list)
    metrics: list[EvaluationMetric] = Field(default_factory=list)


class EvaluationRun(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    option_id: str
    status: EvaluationStatus
    progress: EvaluationProgress
    versions: EvaluationVersions
    seeds: list[int]
    summary: EvaluationSummary | None = None
    error: str | None = None


class EvaluationFrame(BaseModel):
    """One SSE record of the evaluation stream: the aggregate, never per-question truth."""

    model_config = ConfigDict(extra="forbid")

    name: Literal["run"]
    data: dict[str, JsonValue]


class EvaluationOption(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    label: str
    mode: Literal["smoke", "full"]
    question_count: int = Field(ge=0)


class EvaluationOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    identity: dict[str, str]
    can_start: bool
    options: list[EvaluationOption]


class EvaluationRunSubmit(BaseModel):
    model_config = ConfigDict(extra="forbid")

    option_id: str


def envelope_from_bundle(bundle: dict[str, str | None]) -> dict[str, JsonValue]:
    """Map release-bundle columns onto the serialized envelope field names.

    Anchors the bundle does not carry are dropped instead of defaulted, so the
    missing-anchor path stays observable end to end.
    """
    document: dict[str, JsonValue] = {}
    for key, value in bundle.items():
        if value is None:
            continue
        document[key] = value
    return document


def event_names() -> list[str]:
    """The frozen §5.1 semantic events: the coverage denominator the evaluation uses."""
    return [name.value for name in SemanticEventName]


def kernel_event_names() -> list[str]:
    """Evidence the fixed kernel adds, outside the frozen §5.1 coverage set."""
    return [name.value for name in KernelEventName]
