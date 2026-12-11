"""The fixed kernel: versioned assets in, a governed agent out.

``assets`` is the single reader of ``docker/harness/v1`` and refuses an asset set that
declares a tool, tenant, business domain or component version the manifest never
registered.  ``permissions`` resolves one run's authority from the release bundle and
the verified identity and derives sub-agent grants that can only ever be narrower.
``middlewares`` binds each policy document to the AgentScope seam the manifest names,
``team`` applies the team templates through that inheritance, and ``verification`` holds
a final answer back until it can be traced to this run's own tool readings.  ``assembly``
ties the five together into the one entry point the harness calls.

The split is the deliverable: behaviour a reviewer wants to change lives in a versioned
file under ``docker/harness/``, behaviour that must not change lives here.
"""

from __future__ import annotations

from .assembly import AGENT_NAME, MODEL_MODE, GovernedRun, build_governed_run
from .assets import BundleBinding, Component, HarnessAssets, PolicyAssemblyError
from .middlewares import (
    CALIBER_CHECK_ID,
    HardRulePinning,
    PermissionGuard,
    PromptAssembly,
    RetrievalPolicy,
    RuleComplianceMiddleware,
    RunBudgetExceeded,
    policy_middlewares,
)
from .permissions import (
    Grant,
    HardRule,
    Narrowing,
    Scope,
    WideningAttempt,
    kernel_decision,
    narrow_grant,
    permission_context,
    resolve_grant,
)
from .team import Member, TeamCapacity, TeamRouter
from .verification import AnswerBlocked, AnswerGate, AnswerVerifier, RunEvidence, Verdict

__all__ = [
    "AGENT_NAME",
    "AnswerBlocked",
    "AnswerGate",
    "AnswerVerifier",
    "BundleBinding",
    "CALIBER_CHECK_ID",
    "Component",
    "Grant",
    "GovernedRun",
    "HardRule",
    "HardRulePinning",
    "HarnessAssets",
    "Member",
    "MODEL_MODE",
    "Narrowing",
    "PermissionGuard",
    "PolicyAssemblyError",
    "PromptAssembly",
    "RetrievalPolicy",
    "RuleComplianceMiddleware",
    "RunBudgetExceeded",
    "RunEvidence",
    "Scope",
    "TeamCapacity",
    "TeamRouter",
    "Verdict",
    "WideningAttempt",
    "build_governed_run",
    "kernel_decision",
    "narrow_grant",
    "permission_context",
    "policy_middlewares",
    "resolve_grant",
]
