"""迭代 7 后端 · 双层归因与配对反事实评测。

单一界面 :func:`agent_ontology_rsi.counterfactual.engine` 与 :mod:`.http` 承载
§4.2 七层诊断树、§4.4 六类仅限离线的 Oracle 干预、§4.3 的 2×2 反事实回放与配对统计。
契约只在 :mod:`.contracts` 声明，两条账本适配器与 HTTP 面共用同一份规则。
"""

from .contracts import (
    CaseSummary,
    CounterfactualFailure,
    InvalidMatrix,
    RunDetail,
    projection_for,
)

__all__ = [
    "CaseSummary",
    "CounterfactualFailure",
    "InvalidMatrix",
    "RunDetail",
    "projection_for",
]
