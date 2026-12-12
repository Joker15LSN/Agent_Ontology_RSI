"""迭代 8 后端 · 容器化持久化调度与四域跨域演示。

单一界面由 :mod:`.supervisor`（7 角色确定性状态机 + 常驻 Worker）、:mod:`.trigger`
（混合触发/模拟时钟/预算熔断）、:mod:`.overview` 与 :mod:`.http`（同源投影与受控受理）承载；
评测资产在 :mod:`.eval_assets` 与 :mod:`.age`，受控 DAG 在 :mod:`.dag`，发布阶梯桥接到
:mod:`.release`。状态机、阈值与"失败→HTTP 状态码"只在 :mod:`.contracts` 声明，两条账本适配器
（内存 / PostgreSQL）与 CLI、HTTP、selfcheck 共用同一份判定式。
"""

from .contracts import (
    ApproveRequest,
    DETERMINISTIC_ROLES,
    JOB_STATES,
    JOB_TRANSITIONS,
    RollbackRequest,
    SchedulerConflict,
    SchedulerFailure,
    SchedulerForbidden,
    SchedulerInvalid,
    SchedulerInvisible,
    SUPERVISOR_ROLES,
    TriggerRequest,
    budget_state,
    regular_batch_due,
)

__all__ = [
    "ApproveRequest",
    "DETERMINISTIC_ROLES",
    "JOB_STATES",
    "JOB_TRANSITIONS",
    "RollbackRequest",
    "SUPERVISOR_ROLES",
    "SchedulerConflict",
    "SchedulerFailure",
    "SchedulerForbidden",
    "SchedulerInvalid",
    "SchedulerInvisible",
    "TriggerRequest",
    "budget_state",
    "regular_batch_due",
]
