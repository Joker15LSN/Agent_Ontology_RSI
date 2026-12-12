"""迭代 6 离线优化面的单一契约模块：候选状态机、门控阈值与响应结构。

与 ``governance/contracts.py`` 同构——状态机、授权判定和"失败→HTTP 状态码"的映射
只写在这里，HTTP 层与两条账本适配器（内存 / PostgreSQL）都消费同一份规则。

候选是 §3.3 融合算法的产物：Reference Alignment 的偏离步点、GEPA 的按域非支配池与
谱系、ACE Delta 的最小增量补丁，以及可证伪的预测契约。门控只认**活跃基线上同快照、
同题、同模型、同种子的配对复验报告**——缺报告、锚点不一致、兼容性失败一律阻止发布，
四格联合统计（§5.4 CONFLICT_FAIL）留给迭代 7。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, JsonValue

# --------------------------------------------------------------------------- #
# 候选状态机（离线入口推进；HTTP 面永远只读）
# --------------------------------------------------------------------------- #

CANDIDATE_STATES = (
    "proposed",    # 已进入 GEPA 池，尚未对齐/复验
    "aligned",     # Reference Alignment 完成，锁定了最早偏离步点与责任组件
    "replayed",    # 在独立验证输入上完成配对重跑，实际结果带稳定 ID 落账
    "gated",       # 双层确定性门控通过，等待发布签批
    "approved",    # 治理角色签批通过
    "released",    # 已随发布包进入运行时权重注册表
    "rejected",    # 门控或签批否决（终态，证据保留）
    "retired",     # 发布后退役（终态）
)
CANDIDATE_TERMINAL = ("rejected", "retired")

CANDIDATE_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "proposed": ("aligned", "replayed"),
    "aligned": ("replayed",),
    "replayed": ("gated", "rejected"),
    "gated": ("approved", "rejected"),
    "approved": ("released", "rejected"),
    "released": ("retired", "approved"),
    "rejected": (),
    "retired": (),
}


def may_candidate_transition(current: str, to: str) -> bool:
    return to in CANDIDATE_TRANSITIONS.get(current, ())


# --------------------------------------------------------------------------- #
# 双层确定性门控阈值（规格 §5.4 骨架的 Demo 落点；种子可按版本覆盖）
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class GateThresholds:
    min_target_gain: float = 5.0           # 目标问题集提升 >= 5 pp（Demo 以百分点表述）
    max_global_reg_drop: float = 1.0       # 全局回归容忍下降 <= 1 pp
    max_holdout_drop: float = 1.0          # 盲测集容忍下降 <= 1 pp
    max_p95_latency_ratio: float = 1.10    # P95 延迟增幅 <= 10%
    max_token_cost_ratio: float = 1.10     # 单任务 Token 成本增幅 <= 10%
    max_prompt_bloat_ratio: float = 1.25   # Quality Gate: 防 Prompt/Policy 恶性膨胀
    max_negative_interaction: float = -0.02  # 迭代 7 四格联合冲突下限（pp 口径即 -2.0pp）
    # 联合证据契约版本：必须与 counterfactual.joint.JOINT_CONTRACT_VERSION 同值，
    # 由 counterfactual-verify 的 gate-joint-contract-agreement 断言防漂移（不建跨包导入，
    # 避免迭代 6 契约反向依赖迭代 7 模块）。
    joint_contract_version: str = "joint-evidence-v1"
    stability_tolerance_pp: float = 2.0    # 预测核对：实测落在预测 ±该带宽内视为成立
    ci_sample_count: int = 2000            # 95% Bootstrap 重采样次数（固定种子派生）
    leakage_patterns: tuple[str, ...] = ("q_blind", "oracle:", "answer=")
    thresholds_version: str = "gate-thresholds-evo-v1"


GATE_TIERS = ("quality", "performance")
GATE_ITEM_STATUSES = ("pass", "fail", "blocked", "not_run")

# 门控条目的稳定 ID 清单——前端与验收按 ID 断言，顺序即判定顺序。
GATE_ITEM_IDS = (
    "security_redline",
    "core_business_rule",
    "no_new_critical_errors",
    "no_test_leakage",
    "prompt_bloat_ratio",
    "target_gain_ci",
    "global_regression",
    "blind_holdout",
    "p95_latency_ratio",
    "avg_token_cost_ratio",
    "joint_interaction",
)
QUALITY_ITEMS = ("security_redline", "core_business_rule", "no_new_critical_errors", "no_test_leakage", "prompt_bloat_ratio")
PERFORMANCE_ITEMS = (
    "target_gain_ci",
    "global_regression",
    "blind_holdout",
    "p95_latency_ratio",
    "avg_token_cost_ratio",
    "joint_interaction",
)


def gate_item_tier(item_id: str) -> str:
    return "quality" if item_id in QUALITY_ITEMS else "performance"


# --------------------------------------------------------------------------- #
# 响应结构（与前端对齐的共享接口；盲测题干/标签/答案在这些模型里没有落点）
# --------------------------------------------------------------------------- #


class GateItemModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    tier: str
    status: str
    reason: str
    measured: JsonValue | None = None
    threshold: JsonValue | None = None


class ParetoPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    candidate_id: str
    metrics: dict[str, JsonValue]
    non_dominated: bool
    is_parent: bool = False


class ParetoEvidence(BaseModel):
    """GEPA 按题/域粒度的非支配池与候选谱系（§3.3 步骤二）。"""

    model_config = ConfigDict(extra="forbid")

    pool_size: int
    domains: dict[str, list[ParetoPoint]]
    lineage: dict[str, JsonValue] = Field(default_factory=dict)
    sampled_parent_id: str | None = None
    metrics_status: str = "seeded-paired-evidence"


class PredictionContract(BaseModel):
    """AHE 可证伪预测契约（§3.3 步骤三）：补丁必须附带的结构化预测。"""

    model_config = ConfigDict(extra="forbid")

    target_clusters: list[str]
    predicted_delta_acc_pp: float | None = None
    predicted_delta_latency_pct: float | None = None
    non_regression_domains: list[str] = Field(default_factory=list)
    predicted_token_cost_ratio: float | None = None
    contract_version: str = "prediction-evo-v1"


class ActualResults(BaseModel):
    """独立验证输入上重跑得到的可证伪实际结果；未运行/未授权指标保持 null 并带状态。"""

    model_config = ConfigDict(extra="forbid")

    status: str
    measured: dict[str, JsonValue] = Field(default_factory=dict)
    prediction_checks: list[dict[str, JsonValue]] = Field(default_factory=list)
    live_replay: dict[str, JsonValue] | None = None


class CandidateSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    title: str
    domains: list[str]
    status: str


class CandidateDetail(CandidateSummary):
    model_config = ConfigDict(extra="forbid")

    pareto: ParetoEvidence | None = None
    prediction: PredictionContract | None = None
    actual: ActualResults | None = None
    gates: list[GateItemModel] = Field(default_factory=list)
    report_ids: list[str] = Field(default_factory=list)
    release_bundle_id: str | None = None


# --------------------------------------------------------------------------- #
# 失败 → HTTP 状态码（与 governance/contracts.py 同一套映射习惯）
# --------------------------------------------------------------------------- #


class EvolutionFailure(Exception):
    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class CandidateUnavailable(EvolutionFailure):
    status = 404


class GateForbidden(EvolutionFailure):
    status = 403


class InvalidEvidence(EvolutionFailure):
    status = 422


def projection_for(row: dict[str, Any]) -> CandidateDetail:
    """Candidate ledger row -> shared contract body; blind stems have no path through here."""
    detail = CandidateDetail(
        id=str(row["id"]),
        title=str(row["title"]),
        domains=list(row.get("domains") or []),
        status=str(row.get("status") or "proposed"),
        pareto=ParetoEvidence.model_validate(row["pareto"]) if row.get("pareto") else None,
        prediction=PredictionContract.model_validate(row["prediction"]) if row.get("prediction") else None,
        actual=ActualResults.model_validate(row["actual"]) if row.get("actual") else None,
        gates=[GateItemModel.model_validate(item) for item in row.get("gates") or []],
        report_ids=list(row.get("report_ids") or []),
        release_bundle_id=row.get("release_bundle_id"),
    )
    return detail


__all__ = [
    "CANDIDATE_STATES",
    "CANDIDATE_TERMINAL",
    "CANDIDATE_TRANSITIONS",
    "GATE_ITEM_IDS",
    "GATE_ITEM_STATUSES",
    "GATE_TIERS",
    "GateThresholds",
    "ActualResults",
    "CandidateDetail",
    "CandidateSummary",
    "CandidateUnavailable",
    "EvolutionFailure",
    "GateForbidden",
    "GateItemModel",
    "InvalidEvidence",
    "ParetoEvidence",
    "ParetoPoint",
    "PredictionContract",
    "gate_item_tier",
    "may_candidate_transition",
    "projection_for",
]
