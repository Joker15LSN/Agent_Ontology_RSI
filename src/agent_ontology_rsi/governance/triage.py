"""信号 → 工单的分诊面：五类 Demo 信号登记后必须能被治理队列看见。

``register_event`` 在事件落账的同一入口挂上本模块：支持且未预挂工单的信号会按
**确定性签名**（kind + 租户 + 域 + payload 锚点）建单或挂到既有工单——同一信号
重复出现不再多开单，新信号必然在 ``ledger.queue()`` 里出现。订单/指标数值等普通
数据更新不属于信号种类，走数据管线，永不开单。

CLI ``governance-triage`` 把未挂单的历史事件补挂，并用与种子同 kind 的提案模板把
新单真实推进状态机（无锚点可解析的事件停在 DETECTED，理由入转换审计）。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

#: 五类可开单信号（与 docker/seed/governance-v1.json 的 events[].kind 同名）。
SIGNAL_KINDS = frozenset({
    "workload_cold_start",
    "trace_cluster",
    "user_correction",
    "schema_drift",
    "authoritative_release",
})

#: 各类信号的默认治理层级（与种子工单的 tier 保持同一判定口径）。
TIER_BY_KIND = {
    "workload_cold_start": "L2",
    "trace_cluster": "L1",
    "user_correction": "L2",
    "schema_drift": "L2",
    "authoritative_release": "L3",
}

#: L3 工单必须带 Owner 绑定才能被权威 Owner 签批（见 contracts.may_decide）。
OWNER_BINDING_BY_KIND = {"authoritative_release": "org_master_owner"}

#: 分诊单的可证伪预测模板（§2.3-2 要求每单必填）：与同 kind 种子工单的
#: expected_improvements 对齐（tests/test_governance.py 有对拍防漂移）。
PREDICTIONS_BY_KIND: dict[str, list[dict[str, Any]]] = {
    "workload_cold_start": [
        {"metric": "entity_recall@5", "baseline": 0.5, "target": 0.65, "min_delta_pp": 0.0,
         "note": "分诊默认：信号对应概念补齐后 top-5 召回不低于父版本"},
    ],
    "trace_cluster": [
        {"metric": "subgraph_f1", "baseline": 0.4, "target": 0.45, "min_delta_pp": 0.0,
         "note": "分诊默认：派生关系补齐后子图不退化"},
    ],
    "user_correction": [
        {"metric": "constraint_recall", "baseline": 0.5, "target": 0.75, "min_delta_pp": 0.0,
         "note": "分诊默认：口径修订后关键约束召回不退化"},
    ],
    "schema_drift": [
        {"metric": "stale_evidence_fixed", "baseline": 0.0, "target": 1.0, "min_delta_pp": 50.0,
         "note": "分诊默认：候选版本须把漂移映射的过期证据链修复到可复核"},
    ],
    "authoritative_release": [
        {"metric": "entity_recall@5", "baseline": 0.6, "target": 0.65, "min_delta_pp": 0.0,
         "note": "分诊默认：权威对象入本后召回不退化"},
    ],
}

#: payload 里可作签名锚点的键（按优先级取第一个存在的）。
_ANCHOR_KEYS = ("table", "cluster", "concept_id", "doc", "trace_id", "query", "term_id")

#: 锚点键 → 工单标题里的中文说明（Demo 可读性）。
_KIND_LABEL = {
    "workload_cold_start": "workload 冷启动空命中",
    "trace_cluster": "轨迹聚类缺口",
    "user_correction": "用户纠错",
    "schema_drift": "DDL/枚举漂移",
    "authoritative_release": "权威发布变更",
}

DEMO_BASE_VERSION = "O_demo"


def _anchor(event: dict[str, Any]) -> str:
    payload = event.get("payload") or {}
    for key in _ANCHOR_KEYS:
        if key in payload:
            return f"{key}={payload[key]}"
    return f"dedupe={event.get('dedupe_key', '')}"


def triage_issue_id(event: dict[str, Any]) -> str:
    """确定性签名 → 工单 id：同一 kind+租户+域+锚点的信号永远映射到同一张单。"""
    signature = "|".join([
        str(event.get("kind", "")),
        str(event.get("tenant_id", "")),
        str(event.get("business_domain", "")),
        _anchor(event),
    ])
    digest = hashlib.sha1(signature.encode("utf-8")).hexdigest()[:10]
    return f"iss:evt_triage_{event.get('kind', 'unknown')}_{digest}"


def _title(event: dict[str, Any]) -> str:
    return f"[分诊] {_KIND_LABEL.get(str(event.get('kind')), str(event.get('kind')))}：{_anchor(event)}"
def _reason(event: dict[str, Any]) -> str:
    return (
        f"信号自动分诊：kind={event.get('kind')}，锚点={_anchor(event)}，"
        f"payload={json.dumps(event.get('payload') or {}, ensure_ascii=False, sort_keys=True)[:180]}"
    )


def has_actionable_anchor(event: dict[str, Any]) -> bool:
    """payload 是否带可解析锚点（table/cluster/doc…）；纯计数类信号只能停在 DETECTED 留痕。"""
    return any(key in (event.get("payload") or {}) for key in _ANCHOR_KEYS if key != "dedupe")


#: 分诊工单 id 前缀：DB 对 issue.source 只允许五类 kind 或 manual，
#: 区分“信号自动分诊建单”与“种子预挂单”的稳定标识是这个 id 前缀。
TRIAGE_ID_PREFIX = "iss:evt_triage_"


def ensure_issue_for_event(ledger: Any, event: dict[str, Any]) -> str | None:
    """事件已落账且属于支持信号、未挂工单：建单或挂既有单，返回工单 id。

    两个账本适配器共用此函数；幂等完全靠确定性 issue id + ``fetch`` 探测。
    """
    kind = str(event.get("kind", ""))
    if kind not in SIGNAL_KINDS or event.get("issue_id"):
        return None
    issue_id = triage_issue_id(event)
    if ledger.fetch(issue_id) is None:
        ledger.create_issue(
            id=issue_id,
            tenant_id=event["tenant_id"],
            business_domain=event["business_domain"],
            title=_title(event),
            reason=_reason(event),
            source=kind,
            governance_tier=TIER_BY_KIND[kind],
            budget=2,
            owner_binding=OWNER_BINDING_BY_KIND.get(kind, ""),
            base_version=DEMO_BASE_VERSION,
            evidence_refs=[f"event:{event.get('event_id', '')}"],
            expected_improvements=list(PREDICTIONS_BY_KIND[kind]),
        )
    ledger.link_event(event, issue_id)
    return issue_id
