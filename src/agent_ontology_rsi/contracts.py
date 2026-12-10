from enum import StrEnum
from typing import Annotated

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


class SemanticEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: SemanticEventName
    payload: dict[str, JsonValue]


class Trajectory(BaseModel):
    model_config = ConfigDict(extra="forbid")

    envelope: TraceEnvelope
    events: list[SemanticEvent]
