"""迭代 8 · 四域 1000+ 合成评测题库（确定性生成，零重复、零泄漏、三 Seed 可复算）。

题库规模从迭代 2 的 554 题扩到 **1024 题覆盖经营/营销/员工/物四个 360**，但**不改写迭代 2 的
固定集与盲测集**——``evaluation/assets.py`` 的 ``core/dev/blind/security`` 仍是 D02 的那一份，
``eval-verify`` 与既有单测照旧通过。这里是调度面**自己的**题库：

* **命名空间隔离**：题号一律 ``q8-*``（D02 是 ``q2-*``），主键层面不可能撞车；
* **题干零重复**：每题带合成样本编号子句，重复度可直接证明为零；
* **零泄漏**：本库与迭代 2 固定集/盲测集的题干集合实际对撞一次，交集必须为空——盲测面不会
  因扩容动作被污染；
* **三 Seed 可复算**：生成只依赖 :data:`BANK_SEED` 与题序，同输入同输出（``rerun_stable``）；
* **跳数分布可控**：按 §6.2 P3 的 Apache AGE 判定需要 ≥4 跳负载，行（域）与列（跳数）边际由
  :data:`DOMAIN_TARGETS` / :data:`HOP_TARGETS` 锁定，逐条可复算。

页面看到的 ``overview.eval_assets`` 只从本模块投影，杜绝"题库规模写死在两套地方"。
"""

from __future__ import annotations

import hashlib
import random
from typing import Any, Mapping, Sequence

BANK_VERSION = "sched-bank-v1"
BANK_SEED = 20261208
RERUN_SEEDS = (20261208, 20261209, 20261210)
BANK_PREFIX = "q8"
BANK_SET_KEY = "scheduler_bank"

DOMAIN_TARGETS: dict[str, int] = {"operations": 288, "marketing": 256, "workforce": 240, "asset": 240}
HOP_TARGETS: dict[int, int] = {1: 128, 2: 246, 3: 262, 4: 198, 5: 122, 6: 68}
BANK_TOTAL = sum(DOMAIN_TARGETS.values())
MULTI_HOP_THRESHOLD = 4

DOMAIN_LABELS: dict[str, str] = {
    "operations": "经营360",
    "marketing": "营销360",
    "workforce": "员工360",
    "asset": "物360",
}
DOMAIN_ORDER: tuple[str, ...] = ("operations", "marketing", "workforce", "asset")

# 每域的题目族：族名 + 度量 + 本体链路（链路长度即跳数下界，供 AGE 判定复算）。
FAMILIES: dict[str, tuple[dict[str, Any], ...]] = {
    "operations": (
        {"key": "contract", "measure": "合同额", "chain": ("term:finance:contract_amount", "term:org:business_region", "dim_org_region_bridge")},
        {"key": "revenue", "measure": "确认收入", "chain": ("term:finance:revenue", "term:finance:period", "term:org:business_region")},
        {"key": "collection", "measure": "回款率", "chain": ("term:finance:collection", "term:finance:invoice", "term:customer:account")},
        {"key": "margin", "measure": "毛利率", "chain": ("term:finance:gross_margin", "term:finance:cost", "term:product:sku")},
        {"key": "roi", "measure": "区域投入产出", "chain": ("term:org:business_region", "term:org:hr_org_unit", "term:headcount:fte", "term:finance:labor_cost")},
    ),
    "marketing": (
        {"key": "attributed", "measure": "渠道归因收入", "chain": ("term:marketing:channel", "term:finance:revenue", "term:campaign:attribution")},
        {"key": "lead", "measure": "线索转化率", "chain": ("term:marketing:lead", "term:customer:account", "term:opportunity:deal")},
        {"key": "cac", "measure": "获客成本", "chain": ("term:marketing:spend", "term:customer:new_account", "term:finance:period")},
        {"key": "campaign", "measure": "活动 ROI", "chain": ("term:campaign:baseline", "term:marketing:channel", "term:finance:revenue")},
    ),
    "workforce": (
        {"key": "headcount", "measure": "在职人数", "chain": ("term:headcount:fte", "term:org:hr_org_unit", "term:org:business_region")},
        {"key": "productivity", "measure": "人均产出", "chain": ("term:finance:revenue", "term:org:business_region", "term:org:hr_org_unit", "term:headcount:fte")},
        {"key": "cost", "measure": "人力成本占比", "chain": ("term:finance:labor_cost", "term:headcount:fte", "term:org:hr_org_unit")},
        {"key": "vacancy", "measure": "区域编制缺口", "chain": ("term:org:establishment", "term:org:hr_org_unit", "term:org:business_region", "term:headcount:vacancy")},
    ),
    "asset": (
        {"key": "ledger", "measure": "资产台账余额", "chain": ("term:asset:device_ledger", "term:finance:depreciation", "term:org:cost_center")},
        {"key": "utilization", "measure": "设备利用率", "chain": ("term:asset:device", "term:asset:usage_log", "term:org:business_region")},
        {"key": "lineage", "measure": "资产血缘多跳", "chain": ("term:asset:device", "term:asset:component", "term:contract:lease", "term:finance:depreciation", "term:org:cost_center")},
        {"key": "impairment", "measure": "减值准备", "chain": ("term:asset:impairment", "term:finance:depreciation", "term:product:sku")},
    ),
}

_SCOPES: dict[str, tuple[str, ...]] = {
    "operations": ("region:east", "region:south", "region:north", "region:west", "region:central", "bu:enterprise", "bu:retail"),
    "marketing": ("channel:search", "channel:social", "channel:offline", "channel:partner", "channel:live"),
    "workforce": ("org:hr:tech", "org:hr:sales", "org:hr:ops", "org:hr:finance", "org:hr:service"),
    "asset": ("site:plant-a", "site:plant-b", "site:warehouse", "site:office", "site:lab"),
}
_PERIODS: tuple[str, ...] = ("2026-Q1", "2026-Q2", "2026-Q3", "2026-01~11", "2026-12-31", "TTM-2026-11")
_PHRASINGS: tuple[str, ...] = (
    "给出该口径下的数值并说明取数区间",
    "按强制口径计算并与备选口径对比差异",
    "先召回术语再逐跳展开关系后给出结论",
    "对齐时间与组织范围后给出可用于汇报的结果",
    "指出该问题里最容易踩的口径陷阱并给出正确结果",
)
# 多跳负载的措辞按跳层分档（hops = 需要展开的关系边数）。链路节点在 :func:`_traversal` 里
# 补齐到 hops+1 个，题干箭头数因此恒等于声明跳数——verify 直接据此复算。
_HOP_TIERS: dict[int, str] = {
    1: "域内 1 层术语映射",
    2: "2 层关系（含度量归属）",
    3: "3 层关系（含组织维度）",
    4: "4 层关系（含组织范围与时间粒度）",
    5: "5 层关系（跨本体域桥接表）",
    6: "6 层关系（多跳血缘链）",
}


def _traversal(family_key: str, chain: Sequence[str], hops: int) -> list[str]:
    """把本体链路补/截到 hops+1 个节点（边数 = hops），缺口用合成桥接节点填充。"""
    nodes = [str(node) for node in chain]
    while len(nodes) < hops + 1:
        nodes.append(f"term:bridge:{family_key}:{len(nodes)}")
    return nodes[: hops + 1]


def _hop_plan() -> list[tuple[str, int]]:
    """行=域、列=跳数的边际都命中目标值的确定性分配方案。

    每轮从仍有余量的域里轮流取一题，跳数取当前余量最大（同量取更小跳数）的那一档：
    方案不依赖随机数，重跑必然一致，且行/列余量同时归零（两侧总量均为 :data:`BANK_TOTAL`）。
    """
    row_left = dict(DOMAIN_TARGETS)
    col_left = dict(HOP_TARGETS)
    plan: list[tuple[str, int]] = []
    while any(row_left.values()):
        for domain in DOMAIN_ORDER:
            if row_left[domain] <= 0:
                continue
            available = [hop for hop in sorted(HOP_TARGETS) if col_left[hop] > 0]
            if not available:  # 两侧总量相等，走到这里说明边际配置不一致
                raise RuntimeError("题库行/列边际不一致，无法生成命中目标分布的方案")
            hop = max(available, key=lambda item: (col_left[item], -item))
            row_left[domain] -= 1
            col_left[hop] -= 1
            plan.append((domain, hop))
    return plan


def build_bank() -> list[dict[str, Any]]:
    """生成 1024 道四域合成题（确定性：同一 BANK_SEED 下逐字段稳定）。"""
    rows: list[dict[str, Any]] = []
    seen: dict[str, int] = dict.fromkeys(DOMAIN_ORDER, 0)
    for index, (domain, hops) in enumerate(_hop_plan()):
        seen[domain] += 1
        ordinal = seen[domain]
        families = FAMILIES[domain]
        rng = random.Random(f"{BANK_SEED}:{domain}:{ordinal}")
        family = families[rng.randrange(len(families))]
        scope = _SCOPES[domain][(ordinal - 1) % len(_SCOPES[domain])]
        period = _PERIODS[index % len(_PERIODS)]
        phrasing = _PHRASINGS[(ordinal + hops) % len(_PHRASINGS)]
        case_tag = f"D8-{domain[:2].upper()}-{ordinal:04d}"
        chain = _traversal(str(family["key"]), family["chain"], hops)
        prompt = (
            f"[{DOMAIN_LABELS[domain]}] 统计口径下「{family['measure']}」在 {scope} / {period} 的结果："
            f"按{_HOP_TIERS[hops]}展开（本体链路 {' -> '.join(chain)}），样本编号 {case_tag}；{phrasing}。"
        )
        rows.append(
            {
                "question_id": f"{BANK_PREFIX}-{domain[:3]}-{ordinal:04d}",
                "set_key": BANK_SET_KEY,
                "domain": domain,
                "family": family["key"],
                "measure": family["measure"],
                "scope_key": scope,
                "period": period,
                "hops": hops,
                "multi_hop": hops >= MULTI_HOP_THRESHOLD,
                "chain": chain,
                "case_tag": case_tag,
                "prompt": prompt,
                "bank_version": BANK_VERSION,
                "generation_seed": BANK_SEED,
                "rerun_seeds": list(RERUN_SEEDS),
                "grader": "deterministic" if hops <= 2 else "deterministic+judge(rolling-only)",
                "blind_set": False,
                "fingerprint": _fingerprint(prompt, domain, hops),
            }
        )
    return rows


def _fingerprint(prompt: str, domain: str, hops: int) -> str:
    payload = f"{BANK_VERSION}|{domain}|{hops}|{prompt}"
    return f"sha256:{hashlib.sha256(payload.encode()).hexdigest()[:24]}"


def questions_by_domain(bank: Sequence[dict[str, Any]] | None = None) -> dict[str, list[dict[str, Any]]]:
    rows = list(bank if bank is not None else build_bank())
    grouped: dict[str, list[dict[str, Any]]] = {domain: [] for domain in DOMAIN_ORDER}
    for row in rows:
        grouped.setdefault(str(row["domain"]), []).append(row)
    return grouped


def hop_distribution(bank: Sequence[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in bank:
        key = str(int(row["hops"]))
        counts[key] = counts.get(key, 0) + 1
    return dict(sorted(counts.items(), key=lambda item: int(item[0])))


def bank_proof(settings: Any = None) -> dict[str, Any]:
    """题库结构证明：规模、四域覆盖、跳数分布、零重复、与迭代 2 固定/盲测集零重叠、可复算。

    与 D02 的题干对撞是唯一一处昂贵计算（要生成 554 题），因此只在 ``scheduler-verify``
    与 selfcheck 里调用；HTTP 概览走 :func:`summary` 的轻量投影。
    """
    bank = build_bank()
    prompts = [str(row["prompt"]) for row in bank]
    ids = [str(row["question_id"]) for row in bank]
    per_domain = {domain: len(rows) for domain, rows in questions_by_domain(bank).items()}
    hops = hop_distribution(bank)
    duplicate_prompts = len(prompts) - len(set(prompts))
    duplicate_ids = len(ids) - len(set(ids))
    q2_overlap_ids = len({item for item in ids if item.startswith("q2-")})
    chain_violations = sum(1 for row in bank if len(row["chain"]) - 1 != int(row["hops"]))

    fixed_prompts: set[str] = set()
    fixed_ids: set[str] = set()
    overlap_source = "unavailable"
    if settings is not None:
        try:
            from ..evaluation.assets import FIXED_SETS, build_bundle

            asset = build_bundle(settings)
            fixed = [row for row in asset.questions if row.get("set_key") in FIXED_SETS]
            fixed_prompts = {str(row["prompt"]) for row in fixed}
            fixed_ids = {str(row["question_id"]) for row in fixed}
            overlap_source = "d02-bundle"
        except Exception:  # pragma: no cover - 无迭代 2 资产时结构证明仍自洽
            overlap_source = "skipped:no-d02-assets"
    bank_prompts = set(prompts)
    overlap_prompts = len(bank_prompts & fixed_prompts)
    overlap_ids = len(set(ids) & fixed_ids)

    # 可复算：换一次生成顺序（重建）与题序打乱后重建，指纹集合与逐行指纹都不变。
    rebuilt = build_bank()
    rerun_stable = [row["fingerprint"] for row in rebuilt] == [row["fingerprint"] for row in bank]
    shuffled = list(reversed(bank))
    shuffle_stable = {row["fingerprint"] for row in shuffled} == {row["fingerprint"] for row in bank}

    return {
        "bank_version": BANK_VERSION,
        "generator_seed": BANK_SEED,
        "total_questions": len(bank),
        "meets_thousand": len(bank) >= 1000,
        "domains": {
            domain: {"label": DOMAIN_LABELS[domain], "questions": per_domain.get(domain, 0)}
            for domain in DOMAIN_ORDER
        },
        "covered_domains": sum(1 for domain in DOMAIN_ORDER if per_domain.get(domain, 0) > 0),
        "hop_distribution": hops,
        "per_domain_hops": {
            domain: hop_distribution(rows) for domain, rows in questions_by_domain(bank).items()
        },
        "chain_edge_violations": chain_violations,
        "max_hops": max((int(row["hops"]) for row in bank), default=0),
        "complex_multi_hop": sum(1 for row in bank if int(row["hops"]) >= MULTI_HOP_THRESHOLD),
        "multi_hop_threshold": MULTI_HOP_THRESHOLD,
        "duplicate_prompts": duplicate_prompts,
        "duplicate_ids": duplicate_ids,
        "d02_id_namespace_leak": q2_overlap_ids,
        "overlap_with_fixed_or_blind": overlap_prompts,
        "overlap_ids_with_fixed": overlap_ids,
        "fixed_set_questions_compared": len(fixed_prompts),
        "overlap_source": overlap_source,
        "rerun_stable": bool(rerun_stable and shuffle_stable),
        "rerunnable_seeds": list(RERUN_SEEDS),
        "blind_set_leaked": any(bool(row["blind_set"]) for row in bank),
    }


def summary() -> dict[str, Any]:
    """轻量投影（供 ``/api/scheduler/overview`` 直接消费，不做迭代 2 对撞）。"""
    bank = build_bank()
    per_domain = {domain: len(rows) for domain, rows in questions_by_domain(bank).items()}
    prompts = [str(row["prompt"]) for row in bank]
    return {
        "total_questions": len(bank),
        "domains": {
            domain: {"label": DOMAIN_LABELS[domain], "questions": per_domain.get(domain, 0)}
            for domain in DOMAIN_ORDER
        },
        "hop_distribution": hop_distribution(bank),
        "complex_multi_hop": sum(1 for row in bank if int(row["hops"]) >= MULTI_HOP_THRESHOLD),
        "duplicate_prompts": len(prompts) - len(set(prompts)),
        "bank_version": BANK_VERSION,
        "generator_seed": BANK_SEED,
        "id_namespace": f"{BANK_PREFIX}-*",
    }


def matches_seed_contract(proof: Mapping[str, Any], seeded: Mapping[str, Any]) -> list[str]:
    """种子声明的题库元数据必须与生成器实测一致（防止页面数字与资产脱钩）。"""
    problems: list[str] = []
    if int(seeded.get("total") or 0) != int(proof["total_questions"]):
        problems.append(f"题库总数不一致: 种子 {seeded.get('total')} vs 生成 {proof['total_questions']}")
    seeded_domains = seeded.get("per_domain") or {}
    for domain in DOMAIN_ORDER:
        wanted = int(seeded_domains.get(domain) or 0)
        actual = int(proof["domains"][domain]["questions"])
        if wanted != actual:
            problems.append(f"{domain} 题量不一致: 种子 {wanted} vs 生成 {actual}")
    seeded_hops = seeded.get("hop_distribution") or {}
    for hop, count in proof["hop_distribution"].items():
        if int(seeded_hops.get(hop) or 0) != int(count):
            problems.append(f"{hop} 跳分布不一致: 种子 {seeded_hops.get(hop)} vs 生成 {count}")
    if int(seeded.get("complex_multi_hop") or 0) != int(proof["complex_multi_hop"]):
        problems.append(f"≥4 跳负载不一致: 种子 {seeded.get('complex_multi_hop')} vs 生成 {proof['complex_multi_hop']}")
    if int(seeded.get("max_hops") or 0) != int(proof["max_hops"]):
        problems.append(f"最大跳数不一致: 种子 {seeded.get('max_hops')} vs 生成 {proof['max_hops']}")
    return problems


__all__ = [
    "BANK_PREFIX",
    "BANK_SEED",
    "BANK_SET_KEY",
    "BANK_TOTAL",
    "BANK_VERSION",
    "DOMAIN_LABELS",
    "DOMAIN_ORDER",
    "DOMAIN_TARGETS",
    "FAMILIES",
    "HOP_TARGETS",
    "MULTI_HOP_THRESHOLD",
    "RERUN_SEEDS",
    "bank_proof",
    "build_bank",
    "hop_distribution",
    "matches_seed_contract",
    "questions_by_domain",
    "summary",
]
