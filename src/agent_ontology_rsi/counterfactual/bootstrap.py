"""迭代 7 的离线引导：装载版本化预置案例、登记运行队列，并复核账本里的证据绑定。

只有离线一次性进程持有写身份（``ONTOLOGY_EVOLUTION_DATABASE_URL`` → ``demo_evolution``）：
引导做的事是页面身份 ``demo_release`` 做不了的——它对新案例没有写入口，对已完成的报告也只有
SELECT（见 :file:`docker/migrations/0016_iteration7_counterfactual.sql` 的授权矩阵）。

案例素材**不落库**：唯一素材源是版本化种子，装载即 :func:`ledger.audit_seed` 自检；库里再存一份
可能漂移的题集，等于给盲测标准答案开第二个写入口。因此本模块只登记运行行（queued），
四格执行留给 ``counterfactual-runner`` 一次性服务经队列领取。
"""

from __future__ import annotations

from typing import Any

from ..release_center.ledger import make_ledger as make_release_ledger
from ..store import build_store
from .joint import snapshot_content_digest, stable_baseline, verify_joint_evidence
from .ledger import (
    audit_seed,
    load_counterfactual_seed,
    make_counterfactual_ledger,
)

BOOTSTRAP_SUBJECT = "bootstrap"
IDEMPOTENCY_PREFIX = "bootstrap"


def bootstrap(settings: Any, *, enqueue: bool = True) -> dict[str, Any]:
    """把版本化种子里的每个案例登记一条运行；重复执行只读到同一行（幂等键收口）。"""
    seed = load_counterfactual_seed(settings)
    problems = audit_seed(seed)
    if problems:
        raise ValueError("预置案例自检未通过: " + " | ".join(problems[:6]))
    ledger = make_counterfactual_ledger(settings, writer=True)
    rows: list[dict[str, Any]] = []
    for case in seed.cases:
        case_id = str(case["id"])
        if not enqueue:
            rows.append({"case_id": case_id, "run_id": "", "created": False, "status": "not_queued"})
            continue
        # 幂等键带种子版本：换了素材版本即重新登记一轮，而不是把旧案例的结果当作新证据。
        row, created = ledger.create_run(
            case_id,
            idempotency_key=f"{IDEMPOTENCY_PREFIX}-{case_id}-{seed.version}",
            subject=BOOTSTRAP_SUBJECT,
        )
        rows.append(
            {
                "case_id": case_id,
                "run_id": str(row.get("id") or ""),
                "created": bool(created),
                "status": str(row.get("status") or ""),
                "preset_kind": str(row.get("preset_kind") or ""),
            }
        )
    return {
        "ok": True,
        "seed_version": seed.version,
        "backend": settings.store_backend,
        "cases": len(seed.cases),
        "runs": rows,
        "queued": sum(1 for row in rows if row.get("status") == "queued"),
        "notes": ["四格执行由 counterfactual-runner 经队列领取；引导进程只登记，不评测。"],
    }


def verify(settings: Any) -> dict[str, Any]:
    """读取侧复核：账本里每条已完成运行的联合证据绑定是否仍然成立。

    这里刻意**不重跑四格**——重跑是 :mod:`.verify` 的职责。本函数回答的是验收方关心的另一问：
    报告缺失、被换绑、活跃基线被取代、冻结投影内容漂移时，已落账的门控结论还能不能用。
    """
    seed = load_counterfactual_seed(settings)
    ledger = make_counterfactual_ledger(settings)
    baseline = stable_baseline(make_release_ledger(settings).rows())
    store = build_store(settings)
    checks: list[dict[str, Any]] = []
    ok = True

    problems = audit_seed(seed)
    checks.append({"check": "seed-integrity", "ok": not problems, "problems": problems[:6], "seed_version": seed.version})
    ok = ok and not problems

    rows = ledger.runs(limit=50)
    completed = [row for row in rows if str(row.get("status")) == "completed"]
    # 内存账本是进程私有的：新进程读不到上一次 runner 的运行行，"没有记录"在那里不是故障，
    # 而是该后端的固有形状（那条路径的红/绿由 counterfactual/verify.py 在**同进程**里真跑给出）。
    # PostgreSQL 侧账本跨进程共享，缺已完成运行即说明引导/执行链没跑过，必须判负。
    durable = settings.store_backend == "postgres"
    checks.append(
        {
            "check": "runs-recorded",
            "ok": bool(completed) or not durable,
            "total": len(rows),
            "completed": len(completed),
            "statuses": sorted({str(row.get("status")) for row in rows}),
            "note": "" if durable or completed else "内存账本不跨进程留存运行行，离线证据复核需 postgres 后端",
        }
    )
    ok = ok and (bool(completed) or not durable)

    for row in completed:
        # 四格报告按 (案例, 格) 定 ID（见 0016），重跑同一案例会把报告迁移到最新运行。
        # 因此只有"该案例最新那次运行"能拿着现行报告复算；更早的运行本就必须读作
        # "报告缺失"——那是拒绝沿用旧门控结论的正确形状，不是账本损坏，不能算作复核失败。
        newer = any(
            other.get("case_id") == row.get("case_id")
            and other.get("id") != row.get("id")
            and str(other.get("created_at") or "") > str(row.get("created_at") or "")
            for other in completed
        )
        joint = dict(row.get("joint") or {})
        stored = {str(item.get("cell") or item.get("side")): dict(item) for item in ledger.cell_reports(str(row.get("id")))}
        content = snapshot_content_digest(store, str((joint.get("snapshot") or {}).get("data_snapshot") or ""))
        found = verify_joint_evidence(joint, reports=stored, active_baseline=baseline, snapshot_content=content)
        passed = bool(joint) and not found
        checks.append(
            {
                "check": f"joint-binding:{row.get('id')}",
                "ok": passed or newer,
                "case_id": row.get("case_id"),
                "reports": sorted(stored),
                "problems": found[:4],
                "superseded": bool(newer and found),
            }
        )
        ok = ok and (passed or newer)
    return {"ok": ok, "checks": checks, "seed_version": seed.version, "baseline": baseline}


__all__ = ["bootstrap", "verify"]
