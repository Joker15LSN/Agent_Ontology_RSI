"""迭代 8 调度面的单一契约模块：任务状态机、七角色节点、预算熔断阈值与"失败→HTTP 状态码"。

沿用 governance／release_center／counterfactual 的深模块形状：状态机、常量、请求模型与
投影只写在这一处，HTTP 面与两条账本适配器（内存／PostgreSQL）消费同一份规则，验收从任
何一侧都能逐条复算。三条不可让的边界在这里先声明，再由 :mod:`.ledger`／:mod:`.supervisor`
逐条落实：

* **在线只受理与受控写**：页面身份能把任务投进受控入口（``POST /triggers``）或走服务端
  乐观锁的审批／回滚（``/approve``、``/rollback``），但轮次推进、离线扣费、发布放量这些
  "会改变运行时账本"的写只发生在常驻 Worker（离线身份），在线进程连不上那条凭据；
* **模拟时钟只有受信来源**：触发判定、灰度观察时长、Checkpoint 间隔都取
  :func:`runtime.clock_now`（`ONTOLOGY_DEMO_CLOCK` / 离线 ``scheduler-tick --at``），请求体、
  查询串与请求头一律不接受调用方自带时刻——与会话级时钟是同一类缺陷（见架构 §评测面）；
* **幂等键 + 唯一约束兜住重复扣费／重复发布**：每个角色节点带一把 ``idempotency_key``，
  一次扣费、一次发布动作在库侧以唯一键约束，Worker 重启或容器故障恢复后重放只会读到同一行。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr

from ..identity import AUTHORITATIVE_OWNER, GOVERNANCE_APPROVER, RELEASE_MANAGER
from ..release_center.contracts import ROLLBACK_SOURCES

# ---------------------------------------------------------------------------
# 触发、预算与熔断阈值（§5.6）——都是代码读取的锁定策略，页面与请求体无法代填。
# ---------------------------------------------------------------------------
TRIGGER_KINDS = ("regular_batch", "high_priority_event", "cross_domain_roi_demo")
EVENT_TYPES = ("ddl_change", "metric_release", "accuracy_drop")

# 常规批次：累计新增 ≥30 条有效轨迹 或 距上次 Checkpoint 满 7 天触发。
TRAJECTORY_THRESHOLD = 30
DAYS_THRESHOLD = 7
# 高优事件：单业务域准确率下滑 > 5 pp 立即高优触发（严格大于）。
ACCURACY_DROP_PP_THRESHOLD = 5.0
# 熔断器：单次进化最多 8 轮；月度 Token 预算达 80% 告警、100% 暂停常规批次。
MAX_ROUNDS = 8
BUDGET_WARNING_RATIO = 0.80
BUDGET_PAUSE_RATIO = 1.00
# 月度离线 Token 预算（合成 Demo 记账口径，非真实计费）。
MONTHLY_TOKEN_LIMIT = 200_000_000
# 每轮进化在 Demo 记账里消耗的确定性 Token 量（用于把预算推过 80%/100% 边界）。
ROUND_TOKEN_COST = 30_000_000

# 复杂多跳负载阈值：观测到的最长跳数达到该阈值才评估启用 Apache AGE（§6.2 P3）。
AGE_THRESHOLD_HOPS = 4

# ---------------------------------------------------------------------------
# 任务状态机（§5.3 + 共享契约第 2 条列出的八个状态）
# ---------------------------------------------------------------------------
JOB_STATES = (
    "queued",
    "running",
    "awaiting_approval",
    "canary_observing",
    "completed",
    "paused_budget",
    "failed",
    "rolled_back",
)
JOB_TERMINAL = ("completed", "failed", "rolled_back")
JOB_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "queued": ("running", "paused_budget", "failed"),
    "running": ("awaiting_approval", "canary_observing", "completed", "paused_budget", "failed"),
    "awaiting_approval": ("canary_observing", "failed"),
    "canary_observing": ("completed", "rolled_back", "failed"),
    "paused_budget": ("running", "failed"),
    # 终态可被受控回滚重新拉回一次（rolled_back），其余终态不再出边。
    "completed": ("rolled_back",),
    "rolled_back": (),
    "failed": ("queued",),
}


def may_job_transition(current: str, to: str) -> bool:
    return to in JOB_TRANSITIONS.get(current, ())


# ---------------------------------------------------------------------------
# 七个专业角色（§5.3）——确定性状态机的节点，仅在明确节点内按严格 I/O 契约工作。
# ---------------------------------------------------------------------------
SUPERVISOR_ROLES = (
    "observer",
    "diagnosis",
    "ontology_evolver",
    "harness_evolver",
    "evaluation",
    "critic",
    "release_controller",
)
# Release Controller 是 100% 确定性程序；其余六角色在节点内可有 LLM 参与，但接口只吃结构化输入。
DETERMINISTIC_ROLES = ("release_controller",)
# 离线写入面的动作身份（不是七角色节点之一）：常驻 Worker 与一次性 ``scheduler-tick`` 共用它，
# 所以幂等重放按"写入面"判定，而不是按进程标签（见 :func:`ledger.worker_plane_identity`）。
SCHEDULER_WORKER_ROLE = "scheduler_worker"


def role_idempotency_prefix(job_id: str, role: str, attempt: int) -> str:
    return f"{job_id}:{role}:a{attempt}"


# ---------------------------------------------------------------------------
# 受控 L4 DAG 的白名单算子（§3.2 / §6.2）——只允许在这四个算子上编排 Plan DAG。
# ---------------------------------------------------------------------------
L4_OPERATORS = (
    "OntologyPreFetch",
    "ParallelMetricQuery",
    "DynamicTeamSpawn",
    "CrossDomainCaliberVerify",
)
L4_MAX_NODES = 6


# ---------------------------------------------------------------------------
# 跨域审批域 → 有权签批的角色（§6.1 双 Owner：经营 360 + 员工/人力 360）
# ---------------------------------------------------------------------------
BUSINESS_DOMAINS = ("operations", "marketing", "workforce", "asset")
DOMAIN_LABELS = {
    "operations": "经营360",
    "marketing": "营销360",
    "workforce": "员工360",
    "asset": "物360",
}
# 经营 360 由口径权威 Owner 签批；员工 360 由人力/权威负责人（治理签批人）签批；
# 其余两域由治理签批人即可。跨域 ROI 任务要求 operations 与 workforce 两个域**都**签过。
DOMAIN_APPROVAL_ROLES: dict[str, tuple[str, ...]] = {
    "operations": (AUTHORITATIVE_OWNER,),
    "workforce": (GOVERNANCE_APPROVER, AUTHORITATIVE_OWNER),
    "marketing": (GOVERNANCE_APPROVER,),
    "asset": (GOVERNANCE_APPROVER,),
}
# 一键回滚需要发布或安全回滚权限（发布经理 / 口径权威 Owner）。
ROLLBACK_ROLES = (RELEASE_MANAGER, AUTHORITATIVE_OWNER)
# 触发调度（写入任务队列）的授权角色：口径权威、发布经理或治理签批人可发起进化。
TRIGGER_ROLES = (AUTHORITATIVE_OWNER, RELEASE_MANAGER, GOVERNANCE_APPROVER)

# 灰度观察窗口（小时）与放量比例——跨域 ROI 演示走 10% 灰度 + 模拟 24 小时观察。
CANARY_WEIGHT_PERCENT = 10
CANARY_OBSERVE_HOURS = 24

# 签批后放量受阻的容忍 tick 数：发布账本不接受候选时，Worker 最多再试这么多轮就终态失败，
# 而不是每 tick 补一条同样的 note（演示现场会被噪音埋掉真实阻塞原因）。
CANARY_LANDING_BLOCK_LIMIT = 3


# ---------------------------------------------------------------------------
# 请求模型：extra="forbid" 让"偷偷带上身份/租户/时刻字段"在 422 处就失败，而不是被忽略。
# ---------------------------------------------------------------------------
class TriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: StrictStr
    event_type: StrictStr | None = None
    domain: StrictStr | None = None
    accuracy_drop_pp: float | None = None


class ApproveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    domain: StrictStr
    decision: StrictStr
    reason: StrictStr = Field(min_length=1)
    expected_revision: StrictInt


class RollbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # job_id / release_id 二选一即可（服务端按"任务绑定的发布 → 当前灰度 → 当前稳定"次序兜底解析）；
    # expected_revision 是**该发布行**的修订号，与 Version Center 同一套乐观锁口径。
    job_id: StrictStr | None = None
    release_id: StrictStr | None = None
    target_release_id: StrictStr | None = None
    reason: StrictStr = Field(min_length=1)
    expected_revision: StrictInt


# ---------------------------------------------------------------------------
# 失败 → HTTP 状态码：与治理面／版本中心／反事实面同一套习惯。
# 401 无效凭证；403 越权/跨租户/跨身份复用幂等键；404 未知或不可见资源；
# 409 陈旧修订号或同主体同键换体；422 非法输入或缺 Idempotency-Key。
# ---------------------------------------------------------------------------
class SchedulerFailure(Exception):
    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class SchedulerForbidden(SchedulerFailure):
    status = 403


class SchedulerInvisible(SchedulerFailure):
    status = 404


class SchedulerConflict(SchedulerFailure):
    status = 409


class SchedulerInvalid(SchedulerFailure):
    status = 422


def domain_approvable_for_roles(domain: str, roles: Sequence[str]) -> bool:
    return any(role in DOMAIN_APPROVAL_ROLES.get(domain, ()) for role in roles)


def approvable_domains_for_roles(roles: Sequence[str]) -> list[str]:
    return [domain for domain in BUSINESS_DOMAINS if domain_approvable_for_roles(domain, roles)]


def validate_trigger(payload: TriggerRequest) -> None:
    """触发请求的语义校验（Pydantic 之外的取值域校验，越界即 422）。"""
    if payload.kind not in TRIGGER_KINDS:
        raise SchedulerInvalid(f"未知触发类型 {payload.kind!r}")
    if payload.kind == "high_priority_event":
        if payload.event_type not in EVENT_TYPES:
            raise SchedulerInvalid("high_priority_event 需要合法的 event_type")
        # 带域就必须是可归属的业务域：DDL / 口径发布同样按域签批与留痕，写错的域会落到没人认领的高优队列。
        if payload.domain and payload.domain not in DOMAIN_LABELS:
            raise SchedulerInvalid(f"未知业务域 {payload.domain!r}")
        if payload.event_type == "accuracy_drop":
            if payload.domain not in DOMAIN_LABELS:
                raise SchedulerInvalid("accuracy_drop 需要合法的 domain")
            if payload.accuracy_drop_pp is None:
                raise SchedulerInvalid("accuracy_drop 需要 accuracy_drop_pp")


def cross_domain_approval_required(kind: str) -> list[str]:
    """跨域 ROI 演示需要经营 + 员工双 Owner；常规/高优任务只需其触发域的 Owner（若有）。"""
    if kind == "cross_domain_roi_demo":
        return ["operations", "workforce"]
    return []


# ---------------------------------------------------------------------------
# 触发判定与预算熔断（§5.6）——纯函数，只有这一处判定，CLI/HTTP/Worker/单测共用同一份算法。
# ---------------------------------------------------------------------------
def budget_state(tokens_spent: int, monthly_limit: int = MONTHLY_TOKEN_LIMIT) -> dict[str, Any]:
    """月度离线预算的三态判定：告警（≥80%）与常规批次暂停（≥100%）分别落位。

    同一份判定给两套键名：短键（``tokens_spent`` / ``monthly_limit`` / ``ratio``）是调度面
    内部与 CLI 的读法，``tokens_used`` / ``monthly_token_limit`` / ``usage_ratio`` /
    ``warning_threshold`` 是共享 HTTP 契约的读法——两组数字永远同源，不存在第二份预算。
    """
    ratio = (float(tokens_spent) / float(monthly_limit)) if monthly_limit else 0.0
    return {
        "tokens_spent": int(tokens_spent),
        "tokens_used": int(tokens_spent),
        "monthly_limit": int(monthly_limit),
        "monthly_token_limit": int(monthly_limit),
        "remaining_tokens": max(0, int(monthly_limit) - int(tokens_spent)),
        "ratio": round(ratio, 4),
        "usage_ratio": round(ratio, 4),
        "warning_ratio": BUDGET_WARNING_RATIO,
        "warning_threshold": BUDGET_WARNING_RATIO,
        "pause_ratio": BUDGET_PAUSE_RATIO,
        "warning_active": ratio >= BUDGET_WARNING_RATIO,
        "paused_regular": ratio >= BUDGET_PAUSE_RATIO,
        "max_rounds": MAX_ROUNDS,
        # 熔断只停常规批次：紧急安全 / Schema 兼容性校验必须继续（§5.6 明确保留项）。
        "emergency_still_allowed": True,
    }


def regular_batch_due(
    *,
    valid_trajectories: int,
    days_since_checkpoint: float,
    trajectory_threshold: int = TRAJECTORY_THRESHOLD,
    days_threshold: int = DAYS_THRESHOLD,
) -> dict[str, Any]:
    """常规批次触发条件：累计新增 ≥30 条有效轨迹 **或** 距上次 Checkpoint 满 7 天。"""
    by_trajectory = int(valid_trajectories) >= trajectory_threshold
    by_time = float(days_since_checkpoint) >= float(days_threshold)
    reasons: list[str] = []
    if by_trajectory:
        reasons.append(f"新增有效轨迹 {valid_trajectories} ≥ {trajectory_threshold}")
    else:
        reasons.append(f"新增有效轨迹 {valid_trajectories}/{trajectory_threshold} 未达")
    if by_time:
        reasons.append(f"距上次 Checkpoint {days_since_checkpoint:.1f} 天 ≥ {days_threshold} 天")
    else:
        reasons.append(f"距上次 Checkpoint {days_since_checkpoint:.1f}/{days_threshold} 天未达")
    return {
        "due": bool(by_trajectory or by_time),
        "by_trajectory": by_trajectory,
        "by_time": by_time,
        "valid_trajectories": int(valid_trajectories),
        # 同一个数的两个口径名：计数说的是"自上次 Checkpoint 以来新增"，不是全局累计。
        "trajectories_since_checkpoint": int(valid_trajectories),
        "trajectory_threshold": int(trajectory_threshold),
        "days_since_checkpoint": round(float(days_since_checkpoint), 2),
        "days_threshold": int(days_threshold),
        "accuracy_drop_threshold_pp": float(ACCURACY_DROP_PP_THRESHOLD),
        "reason": "；".join(reasons),
    }


def high_priority_due(*, event_type: str | None, accuracy_drop_pp: float | None) -> dict[str, Any]:
    """高优事件判定：DDL 变更与核心指标口径发布直接高优；准确率骤降须严格 > 5 pp。"""
    if event_type in ("ddl_change", "metric_release"):
        return {
            "due": True,
            "rule": "schema_ddl_or_caliber_release",
            "reason": f"{event_type} 属于紧急安全/Schema 兼容性事件，直接进高优队列",
        }
    if event_type == "accuracy_drop":
        drop = float(accuracy_drop_pp or 0.0)
        due = drop > ACCURACY_DROP_PP_THRESHOLD
        return {
            "due": due,
            "rule": "accuracy_drop_pp",
            "accuracy_drop_pp": drop,
            "threshold_pp": ACCURACY_DROP_PP_THRESHOLD,
            "reason": (
                f"单业务域准确率下滑 {drop} pp > {ACCURACY_DROP_PP_THRESHOLD} pp，高优触发"
                if due
                else f"准确率下滑 {drop} pp 未超过 {ACCURACY_DROP_PP_THRESHOLD} pp，按常规批次排队"
            ),
        }
    return {"due": False, "rule": "unknown", "reason": f"未知事件类型 {event_type!r}"}


def rounds_exhausted(round_count: int, max_rounds: int = MAX_ROUNDS) -> bool:
    """轮次熔断：第 8 轮之后受控终止（不是无限重试）。"""
    return int(round_count) >= int(max_rounds)


def canary_window_elapsed(
    *, started_at: str | None, observed_at: str, hours: int = CANARY_OBSERVE_HOURS
) -> dict[str, Any]:
    """模拟灰度观察窗口：以服务端时钟判定满 24 小时，请求侧无法自带时刻。"""
    if not started_at:
        return {"elapsed_hours": 0.0, "required_hours": int(hours), "complete": False, "reason": "灰度尚未开始"}
    started = _parse_iso(str(started_at))
    now = _parse_iso(str(observed_at))
    if started is None or now is None:
        return {"elapsed_hours": 0.0, "required_hours": int(hours), "complete": False, "reason": "灰度时间戳不可解析"}
    elapsed = (now - started).total_seconds() / 3600.0
    return {
        "elapsed_hours": round(elapsed, 3),
        "required_hours": int(hours),
        "complete": elapsed >= float(hours),
        "reason": (
            f"模拟观察 {elapsed:.1f}h ≥ {hours}h，可全量放量"
            if elapsed >= float(hours)
            else f"模拟观察 {elapsed:.1f}h < {hours}h，继续留在灰度观察"
        ),
    }


def _parse_iso(text: str) -> Any:
    from datetime import datetime

    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        from datetime import timezone

        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def approval_gate(job: Mapping[str, Any], approvals: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """双 Owner 放行判定：要求的每个域都必须已 approved；缺哪域就写明待谁签批。"""
    required = cross_domain_approval_required(str(job.get("kind") or ""))
    approved = [str(row.get("domain")) for row in approvals if str(row.get("status")) == "approved"]
    rejected = [str(row.get("domain")) for row in approvals if str(row.get("status")) == "rejected"]
    if not required:
        # 只有跨域 ROI 演示强制双 Owner；其余任务由 Release Controller 的确定性闸门直接判定。
        return {
            "required_domains": [],
            "approved_domains": approved,
            "rejected_domains": rejected,
            "pending_domains": [],
            "ready": True,
            "blocked": bool(rejected),
            "reason": "该任务类型不要求 Owner 签批（跨域 ROI 演示才要求经营360 + 员工360 双 Owner）",
        }
    pending = [domain for domain in required if domain not in approved]
    return {
        "required_domains": list(required),
        "approved_domains": approved,
        "rejected_domains": rejected,
        "pending_domains": pending,
        "ready": bool(required) and not pending and not rejected,
        "blocked": bool(rejected),
        "reason": (
            f"双 Owner 已签批（{'、'.join(DOMAIN_LABELS.get(d, d) for d in approved)}）"
            if required and not pending and not rejected
            else f"待签批域: {'、'.join(DOMAIN_LABELS.get(d, d) for d in pending) or '无'}"
            + (f"；被否决域: {'、'.join(DOMAIN_LABELS.get(d, d) for d in rejected)}" if rejected else "")
        ),
    }


def l4_age_needed(report: Mapping[str, Any] | None) -> bool:
    """AGE 结论读取（页面/Worker 只读这份持久化报告，不在请求现场跑基准）。"""
    return str((report or {}).get("decision") or "") == "enable_age"


# ---------------------------------------------------------------------------
# 签批决策别名：共享契约写 approve / reject，账本存 approved / rejected。
# 归一只在入口发生一次（ledger.approve），落库、审计、门控判定读的都是存储态。
# ---------------------------------------------------------------------------
APPROVAL_DECISIONS: dict[str, str] = {
    "approve": "approved",
    "approved": "approved",
    "reject": "rejected",
    "rejected": "rejected",
}


def normalise_decision(value: Any) -> str:
    key = str(value or "").strip().lower()
    if key not in APPROVAL_DECISIONS:
        raise SchedulerInvalid(f"decision 只接受 approve / reject（收到 {value!r}）")
    return APPROVAL_DECISIONS[key]


# ---------------------------------------------------------------------------
# 详情投影：任务详情的每一个契约键都在这四处纯函数里成形，HTTP／CLI／核验读同一份。
# ---------------------------------------------------------------------------
def actor_subject(actor: Any) -> str | None:
    """签批主体按契约落到字符串（主体名或 null）——把整个 actor 字典漏给页面是类型错误。"""
    if actor is None:
        return None
    if isinstance(actor, Mapping):
        subject = str(actor.get("subject") or actor.get("label") or "").strip()
        return subject or None
    text = str(actor).strip()
    return text or None


def note_text(value: Any) -> str:
    """备注一律是可读单行文本：列表/字典在这里压平，不会漏成 ``['...', '...']`` 这样的 Python 字面量。"""
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, Mapping):
        return "；".join(f"{key}={note_text(item)}" for key, item in value.items() if note_text(item))
    if isinstance(value, (list, tuple, set, frozenset)):
        return "；".join(text for text in (note_text(item) for item in value) if text)
    return str(value).strip()


def role_input_summaries(role_contracts: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    """角色契约声明的输入摘要（种子唯一来源）：未自带 ``input_summary`` 的节点用它兜底。"""
    return {
        str(row.get("role") or ""): str(row.get("inputs") or "")
        for row in role_contracts or ()
        if str(row.get("role") or "")
    }


_STEP_SCALAR_TYPES = (str, int, float, bool)
STEP_SUMMARY_FIELDS = 4
STEP_SUMMARY_CHARS = 200


def output_summary(role: str, output: Mapping[str, Any] | None, *, error: Any = None) -> str | None:
    """节点产出摘要：优先取该角色的契约性结论字段，再退到前几个标量字段（确定性、可复算）。"""
    if error:
        return f"失败：{note_text(error)}"
    row = dict(output or {})
    if not row:
        return None
    parts: list[str] = []
    for key in OUTPUT_HEADLINE_KEYS.get(role, ()):
        if key not in row:
            continue
        value = row[key]
        if isinstance(value, (list, tuple)):
            parts.append(f"{key}={len(value)} 项")
        elif isinstance(value, _STEP_SCALAR_TYPES):
            parts.append(f"{key}={value}")
    for key, value in row.items():
        if len(parts) >= STEP_SUMMARY_FIELDS or key in OUTPUT_HEADLINE_KEYS.get(role, ()):
            continue
        if isinstance(value, _STEP_SCALAR_TYPES):
            parts.append(f"{key}={value}")
    if not parts:
        return f"产出字段：{'、'.join(sorted(row)[:STEP_SUMMARY_FIELDS])}"
    text = "；".join(str(part) for part in parts)
    return text[:STEP_SUMMARY_CHARS]


# 每个角色最能代表"这一步得出了什么"的字段（顺序即摘要顺序）。
OUTPUT_HEADLINE_KEYS: dict[str, tuple[str, ...]] = {
    "observer": ("clusters_detected", "snapshot_version", "observation_id"),
    "diagnosis": ("root_cause", "ontology_probability", "harness_probability"),
    "ontology_evolver": ("patch_id", "operations", "validation"),
    "harness_evolver": ("patch_id", "target_gain_percent", "delta_rules"),
    "evaluation": ("paired", "gain_pp", "gate"),
    "critic": ("verdict", "failed", "warnings"),
    "release_controller": ("verdict", "action", "release_id", "weights_sum_percent"),
}


def step_view(step: Mapping[str, Any], *, role_inputs: Mapping[str, str] | None = None) -> dict[str, Any]:
    """七角色节点行 → 契约节点视图（role/status/attempt/idempotency_key/input_summary/output_summary/updated_at）。"""
    row = dict(step or {})
    role = str(row.get("role") or "")
    status = str(row.get("status") or "pending")
    attempt = int(row.get("attempt") or 0)
    output = dict(row.get("output") or {})
    error = row.get("error")
    updated_at = row.get("updated_at") or row.get("finished_at") or row.get("started_at") or row.get("created_at")
    summary = note_text(row.get("output_summary")) or output_summary(role, output, error=error)
    if status == "done" and not summary:
        # 跑完但没有可摘要的字段：给出"确实跑过"的说明，而不是留 null 让页面写"待产出"。
        summary = "执行完成（该节点无标量产出字段）"
    return {
        "role": role,
        "status": status,
        "attempt": attempt,
        "attempts": int(row.get("attempts") or attempt),
        "idempotency_key": str(row.get("idempotency_key") or ""),
        "input_summary": note_text(row.get("input_summary")) or str((role_inputs or {}).get(role) or "") or None,
        "output_summary": summary,
        "updated_at": str(updated_at) if updated_at else None,
        "step_id": str(row.get("step_id") or ""),
        "started_at": str(row["started_at"]) if row.get("started_at") else None,
        "finished_at": str(row["finished_at"]) if row.get("finished_at") else None,
        "deterministic": bool(row.get("deterministic")) or role in DETERMINISTIC_ROLES,
        "error": note_text(error) or None,
        "output": output,
    }


def approval_view(entry: Mapping[str, Any] | None, *, job_id: str = "", domain: str = "") -> dict[str, Any]:
    """签批行 → 契约视图：``actor`` 是主体字符串或 null，未签的域以 pending 占位。"""
    row = dict(entry or {})
    key = str(domain or row.get("domain") or "")
    stored = str(row.get("status") or "pending")
    status = stored if stored in ("pending", "approved", "rejected") else "pending"
    decided_at = row.get("decided_at")
    return {
        "domain": key,
        "required_role": str(row.get("required_role") or "/".join(DOMAIN_APPROVAL_ROLES.get(key, ()))),
        "status": status,
        "actor": actor_subject(row.get("actor")),
        "reason": note_text(row.get("reason")) or None,
        "decided_at": str(decided_at) if (decided_at and status != "pending") else None,
        "label": DOMAIN_LABELS.get(key, key),
        "actor_role": str(row["actor"].get("role") or "") if isinstance(row.get("actor"), Mapping) else "",
        "approval_id": str(row.get("approval_id") or (f"sapp-{job_id}-{key}" if job_id else "")),
        "idempotency_key": str(row.get("idempotency_key") or ""),
        "created_at": str(row.get("created_at")) if row.get("created_at") else None,
    }


def approvals_view(job: Mapping[str, Any], approvals: Sequence[Mapping[str, Any]] | None) -> list[dict[str, Any]]:
    """签批清单 = 已落库的签批 + 必签域的 pending 占位。

    占位与 :func:`approval_gate` 的 ``pending_domains`` 出自同一个
    :func:`cross_domain_approval_required`，所以"门还差哪个域"和"表格里有几行 pending"不可能分叉——
    双 Owner 一张未签时页面拿到的就不是空数组，审批台仍能渲染出两行可点的按钮。
    """
    row = dict(job or {})
    job_id = str(row.get("id") or "")
    signed = {str((entry or {}).get("domain") or ""): dict(entry or {}) for entry in approvals or ()}
    required = cross_domain_approval_required(str(row.get("kind") or ""))
    views = [
        approval_view(signed.pop(domain, None) or {"status": "pending"}, job_id=job_id, domain=domain)
        for domain in required
    ]
    views.extend(approval_view(entry, job_id=job_id, domain=domain) for domain, entry in signed.items())
    return views


def canary_view(canary: Mapping[str, Any] | None, *, observed_at: str | None = None) -> dict[str, Any] | None:
    """灰度观察态：**只有真开始观察才非空**，观察时长与晋升就绪按服务端时钟现场派生。

    签批齐备但 Worker 尚未放量时，任务上挂的是"计划态"（见 :func:`canary_plan_view`）——
    把它当成灰度返回会让页面显示一个权重 0、无起始时间的假灰度，24 小时窗口也会从签批时刻起算。
    """
    row = dict(canary or {})
    started_at = str(row.get("started_at") or "")
    if not started_at:
        return None
    hours = int(row.get("observe_hours") or CANARY_OBSERVE_HOURS)
    status = str(row.get("status") or "observing")
    window = canary_window_elapsed(started_at=started_at, observed_at=str(observed_at or started_at), hours=hours)
    return {
        "release_id": str(row.get("release_bundle_id") or ""),
        "weight_percent": int(row.get("weight_percent") or 0),
        "started_at": started_at,
        "observe_hours_required": hours,
        "observe_hours_elapsed": float(window["elapsed_hours"]),
        "ready_to_promote": bool(window["complete"]) and status == "observing",
        "status": status,
        "window_reason": str(window.get("reason") or ""),
        "planned_weight_percent": int(row.get("planned_weight_percent") or CANARY_WEIGHT_PERCENT),
        "approved_at": str(row["approved_at"]) if row.get("approved_at") else None,
        "promoted_at": str(row["promoted_at"]) if row.get("promoted_at") else None,
        "rolled_back_at": str(row["rolled_back_at"]) if row.get("rolled_back_at") else None,
        "checks": [dict(item) for item in row.get("checks") or [] if isinstance(item, Mapping)],
        "routing": dict(row.get("routing") or {}),
    }


def canary_plan_view(canary: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """放量前的计划态（签批已齐、等待离线 Worker 落地）——保留证据，但不冒充生效中的灰度。"""
    row = dict(canary or {})
    if not row:
        return None
    return {
        "status": str(row.get("status") or ""),
        "release_id": str(row.get("release_bundle_id") or ""),
        "weight_percent": int(row.get("weight_percent") or 0),
        "planned_weight_percent": int(row.get("planned_weight_percent") or CANARY_WEIGHT_PERCENT),
        "observe_hours": int(row.get("observe_hours") or CANARY_OBSERVE_HOURS),
        "approved_at": str(row["approved_at"]) if row.get("approved_at") else None,
        "checks": [dict(item) for item in row.get("checks") or [] if isinstance(item, Mapping)],
        "blocked": dict(row.get("block") or {}) or None,
        "note": "签批只抬任务状态；灰度权重由离线 Worker 的 release_controller 节点写进发布账本",
    }


def l4_dag_view(l4_dag: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """受控 L4 DAG：契约要 ``validated`` 布尔，判定式仍是闸门自己写的 ``gate == "pass"``。"""
    row = dict(l4_dag or {})
    if not row:
        return None
    return {
        **row,
        "operators": list(row.get("operators") or []),
        "nodes": [dict(node) for node in row.get("nodes") or []],
        "validated": str(row.get("gate") or "") == "pass" and not list(row.get("problems") or []),
    }


# ---------------------------------------------------------------------------
# 投影：overview / jobs / job detail / versions 只从这份共享结构组装，杜绝两套账本。
# ---------------------------------------------------------------------------
def job_summary(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "kind": str(row.get("kind") or ""),
        "priority": str(row.get("priority") or "regular"),
        "domain": str(row.get("domain") or ""),
        "tenant": str(row.get("tenant") or ""),
        "status": str(row.get("status") or "queued"),
        "trigger_reason": str(row.get("trigger_reason") or ""),
        "idempotency_key": str(row.get("idempotency_key") or ""),
        "round_count": int(row.get("round_count") or 0),
        "max_rounds": int(row.get("max_rounds") or MAX_ROUNDS),
        "tokens_spent": int(row.get("tokens_spent") or 0),
        "snapshot_version": str(row.get("snapshot_version") or ""),
        "release_bundle_id": str(row.get("release_bundle_id") or ""),
        "revision": int(row.get("revision") or 0),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
    }


def job_detail(
    row: dict[str, Any],
    *,
    role_inputs: Mapping[str, str] | None = None,
    observed_at: str | None = None,
) -> dict[str, Any]:
    """任务详情的唯一投影：节点轨迹、双 Owner 签批门、灰度观察态、L4/跨域对齐证据。

    ``observed_at`` 是服务端时钟读到的"现在"（HTTP 面传入，离线读取退到任务最后写入时间）：
    灰度观察时长与"是否可晋升"由它派生，请求侧永远带不进时刻。
    """
    detail = job_summary(row)
    stored_canary = dict(row.get("canary") or {})
    detail.update(
        {
            "steps": [step_view(step, role_inputs=role_inputs) for step in row.get("steps") or []],
            # 入队身份是"谁把这批投进队列"的证据：在线受控受理落在人工授权身份上，
            # Worker 自动触发落在 worker:* 身份上（§5.6 混合触发的两条腿在详情里可分辨）。
            "triggered_by": {
                "subject": str(row.get("subject") or ""),
                "role": str((dict(row.get("idempotency") or {}).get("actor") or {}).get("role") or ""),
                "label": str((dict(row.get("idempotency") or {}).get("actor") or {}).get("label") or ""),
                "tenant": str(row.get("tenant") or ""),
            },
            "approvals": approvals_view(row, row.get("approvals") or []),
            # 双 Owner 放行判定是派生字段，但 Worker 在判定期就落过一份带 dual_owner/decided_at 的
            # 决策留痕：这里以派生结果覆盖状态类字段、保留留痕字段，消费方不必各自再拼一遍规则。
            "approval_gate": {
                **dict(row.get("approval_gate") or {}),
                **approval_gate(row, row.get("approvals") or []),
            },
            "canary": canary_view(stored_canary, observed_at=observed_at),
            "canary_plan": canary_plan_view(stored_canary),
            # 租约归属：Worker 巡检与"谁在跑这一批"的可读证据（契约摘要字段之外的诊断附加键）。
            "lease_worker": str(row.get("lease_worker") or ""),
            "heartbeat_at": str(row["heartbeat_at"]) if row.get("heartbeat_at") else None,
            "l4_dag": l4_dag_view(row.get("l4_dag")),
            "cross_domain_alignment": (
                alignment_view(dict(row["cross_domain_alignment"])) if row.get("cross_domain_alignment") else None
            ),
            "failures": [dict(item) for item in row.get("failures") or []],
            "notes": [text for text in (note_text(note) for note in row.get("notes") or []) if text],
        }
    )
    return detail


def alignment_view(alignment: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """跨域对齐证据的契约视图：``time_grain`` 是可读口径串，另给 ``org_scope_aligned`` 布尔。"""
    row = dict(alignment or {})
    if not row:
        return None
    org_scope = row.get("org_scope")
    org_aligned = row.get("org_scope_aligned")
    if org_aligned is None:
        org_aligned = str(dict(org_scope or {}).get("status") or "") == "aligned"
    return {
        **row,
        "domains": [str(domain) for domain in row.get("domains") or []],
        "time_grain": str(row.get("time_grain") or ""),
        "org_scope_aligned": bool(org_aligned),
        "regions": [str(item) for item in row.get("regions") or []],
    }


def version_row(row: dict[str, Any], *, active_release_id: str, rollback_target_available: bool = False) -> dict[str, Any]:
    """版本历史行：与 Version Center 同源（读同一份发布账本），can_rollback 由服务端判定。

    ``can_rollback`` 说的是"这一行能不能被回滚掉"：它正在承接流量（:data:`ROLLBACK_SOURCES`
    且权重 > 0），并且账本里存在可回退的前序发布。判定放在服务端，页面只按 flags 渲染按钮——
    晋升到 100% 之后回滚按钮若因为"它就是当前活跃发布"而变灰，恰恰是事故现场最需要它的时候。
    """
    status = str(row.get("status") or "")
    weight = int(row.get("weight_percent") or 0)
    return {
        "release_id": str(row["id"]),
        "ontology_version": str((row.get("anchors") or {}).get("ontology_version") or row.get("ontology_version") or ""),
        "harness_version": str(row.get("harness_version") or ""),
        "model_version": str((row.get("anchors") or {}).get("model_version") or row.get("model_version") or ""),
        "status": status,
        "weight_percent": weight,
        "revision": int(row.get("revision") or 0),
        "domains": list(row.get("domains") or (row.get("anchors") or {}).get("domains") or []),
        "is_active_release": bool(active_release_id) and str(row["id"]) == active_release_id,
        "can_rollback": bool(status in ROLLBACK_SOURCES and weight > 0 and rollback_target_available),
        "updated_at": str(row["updated_at"]) if row.get("updated_at") else None,
    }


__all__ = [
    "ACCURACY_DROP_PP_THRESHOLD",
    "AGE_THRESHOLD_HOPS",
    "ApproveRequest",
    "BUDGET_PAUSE_RATIO",
    "BUDGET_WARNING_RATIO",
    "BUSINESS_DOMAINS",
    "CANARY_LANDING_BLOCK_LIMIT",
    "CANARY_OBSERVE_HOURS",
    "CANARY_WEIGHT_PERCENT",
    "DETERMINISTIC_ROLES",
    "DOMAIN_APPROVAL_ROLES",
    "DOMAIN_LABELS",
    "EVENT_TYPES",
    "JOB_STATES",
    "JOB_TERMINAL",
    "JOB_TRANSITIONS",
    "L4_MAX_NODES",
    "L4_OPERATORS",
    "MAX_ROUNDS",
    "MONTHLY_TOKEN_LIMIT",
    "ROLLBACK_ROLES",
    "ROUND_TOKEN_COST",
    "SCHEDULER_WORKER_ROLE",
    "SchedulerConflict",
    "SchedulerForbidden",
    "SchedulerFailure",
    "SchedulerInvalid",
    "SchedulerInvisible",
    "SUPERVISOR_ROLES",
    "TRAJECTORY_THRESHOLD",
    "TRIGGER_KINDS",
    "TRIGGER_ROLES",
    "TriggerRequest",
    "approval_gate",
    "approvable_domains_for_roles",
    "approvals_view",
    "alignment_view",
    "budget_state",
    "canary_plan_view",
    "canary_view",
    "canary_window_elapsed",
    "cross_domain_approval_required",
    "domain_approvable_for_roles",
    "high_priority_due",
    "job_detail",
    "job_summary",
    "l4_age_needed",
    "l4_dag_view",
    "may_job_transition",
    "normalise_decision",
    "note_text",
    "output_summary",
    "regular_batch_due",
    "role_idempotency_prefix",
    "role_input_summaries",
    "rounds_exhausted",
    "step_view",
    "validate_trigger",
    "version_row",
]
