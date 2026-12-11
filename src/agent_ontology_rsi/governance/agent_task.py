"""L4 端到端评估的真实执行体：一条完整 Agent 任务链（browse → resolve → 业务取数 → 作答）。

与在线 Demo 同一条 AgentScope 链路（``Agent`` + ``reply_stream`` + FunctionTool），
只是模型换成确定性的治理任务策略模型：先 ``browse_terms`` 拿候选概念，再把**真实
工具结果**里的 id 交给 ``resolve_semantics`` 解析；当任务要求业务数值时，复用在线
Demo 同一个只读业务取数工具 ``query_contract_metric``（:mod:`..tools.DemoTools`）对
同一只读快照真实取数，最终作答携带业务数值与口径约束结论。父/候选两侧共用同一任务
集、同一 harness/模型/快照/seed，逐任务留下可回溯的 trace 锚点；任务是否通过由执行
完整性 + 期望覆盖 + **期望业务输出**共同裁决——命中术语却没有产出（或产出错误）业务
结果判失败，而不是只看检索召回（召回仍归 L3）。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator

from agentscope.agent import Agent
from agentscope.formatter import OpenAIChatFormatter
from agentscope.message import Msg, TextBlock, ToolCallBlock, UserMsg
from agentscope.model import ChatModelBase, ChatResponse, ChatUsage
from agentscope.tool import FunctionTool, Toolkit, ToolChunk

from ..contracts import SemanticEventName
from ..demo_model import (
    DemoCredential,
    _answered_call_ids,
    _tool_results,
    estimate_tokens,
)
from ..ontology.contracts import ResolveRequest
from ..script import DemoScript
from ..tools import READ_ONLY_PERMISSION, DemoTools, RunCollector, _json_response
from .snapshot import SnapshotUnavailable

L4_BROWSE_LIMIT = 5
L4_RESOLVE_DEPTH = 2
BUSINESS_TOOL = "query_contract_metric"
BUSINESS_VALUE_MARKERS = ("多少", "数值")
_BUSINESS_REGIONS = ("华东", "华北", "华南", "华中", "西南", "西北", "东北")
L4_SYSTEM_PROMPT = """你是治理评估专用的最小任务代理（Demo）。
严格按顺序完成一次本体驱动问答：先调用 browse_terms 浏览问题关键词，
再把浏览结果返回的概念标识原样交给 resolve_semantics 解析，
若问题要求业务数值则继续调用 query_contract_metric 在只读快照上取数，
最后只用工具返回的标识与数值作答，不要臆测。"""


def demands_business_value(query: str) -> bool:
    """任务文本是否在索取业务数值（命中则必须真实取数并落进最终作答）。"""
    return any(marker in query for marker in BUSINESS_VALUE_MARKERS)


def business_request(task: dict[str, Any]) -> dict[str, Any] | None:
    """确定性地从任务文本推导业务取数参数；推导不出返回 None（声明侧随后判失败）。"""
    declared = bool((task.get("expected_outcome") or {}).get("tool_results"))
    query = task.get("query", "")
    if not (declared or demands_business_value(query)):
        return None
    region = next((name for name in _BUSINESS_REGIONS if name in query), None)
    year = re.search(r"(20\d{2})\s*年", query)
    if region is None or year is None:
        return None
    return {
        "tool": BUSINESS_TOOL,
        "arguments": {
            "region": region,
            "signed_year": int(year.group(1)),
            "caliber": "signed" if "签约" in query else "all",
        },
    }


class GovernanceTaskModel(ChatModelBase):
    """确定性策略模型：browse → resolve →（按需）业务取数 → 作答，全部轮次由脚本化规则给出。"""

    def __init__(self, task: dict[str, Any], *, seed: int, allow_business: bool = False) -> None:
        super().__init__(
            credential=DemoCredential(),
            model="demo-scripted:governance-l4-v1",
            parameters=ChatModelBase.Parameters(),
            stream=True,
            max_retries=0,
        )
        self.query = task.get("query", "")
        # 只在业务取数工具真的挂上了时才规划该轮，避免对未注册工具发起调用。
        self.business = business_request(task) if allow_business else None
        self.seed = seed
        self.formatter = OpenAIChatFormatter()

    async def _call_api(
        self,
        model_name: str,
        messages: list[Msg],
        tools: list[dict] | None = None,
        tool_choice: Any = None,
        **kwargs: Any,
    ) -> ChatResponse | AsyncGenerator[ChatResponse, None]:
        answered = _answered_call_ids(messages)
        if "l4-browse" not in answered:
            return self._tool_round(ToolCallBlock(
                id="l4-browse",
                name="browse_terms",
                input=json.dumps({"query": self.query}, ensure_ascii=False, sort_keys=True),
            ))
        results = _tool_results(messages)
        if "l4-resolve" not in answered:
            browse = results.get("l4-browse") or {}
            concept_ids = [str(item) for item in (browse.get("returned_ids") or [])][:L4_BROWSE_LIMIT]
            return self._tool_round(ToolCallBlock(
                id="l4-resolve",
                name="resolve_semantics",
                input=json.dumps({"concept_ids": concept_ids}, ensure_ascii=False, sort_keys=True),
            ))
        if self.business and "l4-business" not in answered:
            return self._tool_round(ToolCallBlock(
                id="l4-business",
                name=self.business["tool"],
                input=json.dumps(self.business["arguments"], ensure_ascii=False, sort_keys=True),
            ))
        browse = results.get("l4-browse") or {}
        resolve = results.get("l4-resolve") or {}
        parts = [
            f"浏览命中 {','.join(browse.get('returned_ids') or []) or '无'}",
            f"解析术语 {','.join(resolve.get('returned_terms') or []) or '无'}",
            f"解析约束 {','.join(resolve.get('returned_constraints') or []) or '无'}",
        ]
        biz = results.get("l4-business") or {}
        if biz.get("amount_wan"):
            parts.append(
                f"按{'已签约' if biz.get('caliber') == 'signed' else '全量'}口径，"
                f"{biz.get('signed_year')} 年{biz.get('region')}区域合同额为 {biz['amount_wan']} 万元，"
                f"覆盖 {biz.get('contract_count')} 份合同，口径约束 {biz.get('constraint_id')} "
                f"{'已满足' if biz.get('applied') else '已修复'}"
            )
        elif self.business:
            parts.append("业务取数未产出结果")
        return self._answer_round("L4 任务执行完成：" + "；".join(parts) + "。")

    async def _tool_round(self, call: ToolCallBlock) -> AsyncGenerator[ChatResponse, None]:
        yield ChatResponse(content=[call], is_last=False)
        yield ChatResponse(
            content=[call],
            is_last=True,
            usage=self._usage(call.name),
        )

    async def _answer_round(self, text: str) -> AsyncGenerator[ChatResponse, None]:
        for piece in _chunks(text)[:-1]:
            yield ChatResponse(content=[TextBlock(id="l4-answer", text=piece)], is_last=False)
        yield ChatResponse(
            content=[TextBlock(id="l4-answer", text=text)],
            is_last=True,
            usage=self._usage(text),
        )

    def _usage(self, text: str) -> ChatUsage:
        return ChatUsage(
            input_tokens=estimate_tokens(self.query),
            output_tokens=estimate_tokens(text),
            time=0.0,
            metadata={"simulated": True, "seed": self.seed, "model": self.model},
        )


def _chunks(text: str, size: int = 14) -> list[str]:
    if not text:
        return []
    return [text[index: index + size] for index in range(0, len(text), size)]


@dataclass
class GovernanceTaskTools:
    """把 OntologyReader 的 browse/resolve 两个读面挂成真实工具，并记录语义事件。

    给出 ``data``（只读业务快照）时额外注册在线 Demo 同款 ``query_contract_metric``，
    其返回 payload 逐次收集进 ``business_results`` 供评分核对。
    """

    reader: Any
    scope: Any
    collector: RunCollector
    data: Any | None = None
    business_results: list[dict[str, Any]] = field(default_factory=list)

    def build(self) -> list[FunctionTool]:
        common = {
            "is_concurrency_safe": False,
            "permission": READ_ONLY_PERMISSION,
            "is_read_only": True,
        }
        tools = [
            FunctionTool(
                self.browse_terms,
                name="browse_terms",
                description="按关键词浏览本版本术语，返回命中的概念标识。",
                **common,
            ),
            FunctionTool(
                self.resolve_semantics,
                name="resolve_semantics",
                description="解析概念标识，返回该版本内的术语、映射与约束。",
                **common,
            ),
        ]
        if self.data is not None:
            tools.append(FunctionTool(
                self.query_contract_metric,
                name=BUSINESS_TOOL,
                description="按区域/年份/口径在只读快照上查询合同额与合同数（只读业务取数）。",
                **common,
            ))
        return tools

    async def browse_terms(self, query: str) -> ToolChunk:
        """Browse ontology terms in the pinned version.

        Args:
            query (str): the task keyword to browse.
        """
        result = self.reader.browse(
            self.scope,
            query=query,
            limit=L4_BROWSE_LIMIT,
            domain=None,
            kind=None,
        )
        items = list(result.results)
        payload = {
            "query": query,
            "returned_ids": [item.id for item in items],
            "scores": [getattr(item, "score", None) for item in items],
            "empty_hit": not items,
        }
        self.collector.record(SemanticEventName.ONTOLOGY_BROWSE, payload)
        return _json_response(payload)

    async def resolve_semantics(self, concept_ids: list[str]) -> ToolChunk:
        """Resolve concepts against the pinned version.

        Args:
            concept_ids (list[str]): concept identifiers to resolve.
        """
        resolved = self.reader.resolve(
            self.scope,
            ResolveRequest(concept_ids=list(concept_ids), depth=L4_RESOLVE_DEPTH),
        )
        payload = {
            "concept_ids": list(concept_ids),
            "returned_terms": [term.id for term in getattr(resolved, "terms", [])],
            "returned_mappings": [item.id for item in getattr(resolved, "mappings", [])],
            "returned_constraints": [item.id for item in getattr(resolved, "constraints", [])],
            "returned_relations": [
                (edge.source_id, edge.target_id) for edge in getattr(resolved, "relations", [])
            ],
        }
        self.collector.record(SemanticEventName.ONTOLOGY_RESOLVE, payload)
        return _json_response(payload)

    async def query_contract_metric(
        self,
        region: str,
        signed_year: int,
        caliber: str,
    ) -> ToolChunk:
        """Aggregate the contract metric from the pinned read-only snapshot.

        Args:
            region (str): the sales region name.
            signed_year (int): the contract year.
            caliber (str): ``signed`` for the authoritative caliber, ``all`` otherwise.
        """
        demo = DemoTools(
            data=self.data,
            collector=self.collector,
            script=DemoScript("script-v1", "governance", ()),
        )
        try:
            chunk = await demo.query_contract_metric(region, int(signed_year), caliber)
        except SnapshotUnavailable as error:
            # 快照缺失/不可达/版本不匹配是评估结论，不是评估器崩溃——留诊断给评分。
            self.business_results.append({"snapshot_error": str(error)})
            return _json_response({"error": str(error)})
        payload = getattr(chunk, "metadata", None)
        self.business_results.append(dict(payload) if isinstance(payload, dict) else {})
        return chunk


def _value_matches(expected: Any, actual: Any) -> bool:
    if actual is None and expected is not None:
        return False
    if isinstance(expected, bool) or isinstance(actual, bool):
        return bool(expected) == bool(actual)
    try:
        return float(expected) == float(actual)
    except (TypeError, ValueError):
        return str(expected) == str(actual)


def _score_business_outcome(
    task: dict[str, Any],
    *,
    business: dict[str, Any] | None,
    answer: str,
) -> tuple[bool, str, bool]:
    """返回 (业务输出是否成立, 失败原因, 该任务是否索取业务输出)。"""
    outcome = task.get("expected_outcome") or {}
    tool_results = outcome.get("tool_results") or {}
    answer_tokens = outcome.get("answer_contains") or []
    required = bool(tool_results) or (
        not outcome and demands_business_value(task.get("query", ""))
    )
    if business and business.get("snapshot_error"):
        return False, f"业务快照不可用：{business['snapshot_error']}", required
    if tool_results or (required and not outcome):
        if business is None:
            reason = "声明的业务取数未执行（缺只读快照或取数参数推导失败）" if tool_results \
                else "任务要求业务数值但未执行只读取数工具"
            return False, reason, required
    if tool_results:
        mismatched = [
            f"{key} 期望 {expected}、实际 {business.get(key)}"
            for key, expected in tool_results.items()
            if not _value_matches(expected, business.get(key))
        ]
        if mismatched:
            return False, "业务输出与期望不符：" + "；".join(mismatched), required
    if required and not outcome:
        amount = str((business or {}).get("amount_wan") or "")
        if not amount or amount not in answer or "万元" not in answer:
            return False, "业务取数数值未体现在最终作答", required
    missing = [token for token in answer_tokens if token not in answer]
    if missing:
        return False, "最终作答缺少期望结论：" + ",".join(missing), required
    return True, "", required


def run_question(
    task: dict[str, Any],
    *,
    reader: Any,
    scope: Any,
    seed: int,
    data: Any | None = None,
) -> dict[str, Any]:
    """离线跑通一条完整 Agent 任务链并给出结构化裁决（不抛异常：失败即结果）。"""
    collector = RunCollector()
    tools = GovernanceTaskTools(reader, scope, collector, data)
    agent = Agent(
        name="governance-l4-task",
        system_prompt=L4_SYSTEM_PROMPT,
        model=GovernanceTaskModel(task, seed=seed, allow_business=data is not None),
        toolkit=Toolkit(tools=tools.build()),
        middlewares=[],
    )
    trace_anchor = hashlib.sha256(
        f"{task.get('task_id')}|{getattr(scope, 'ontology_ver', '')}|{seed}".encode()
    ).hexdigest()[:32]

    async def _drive() -> str:
        answer = ""
        async for event in agent.reply_stream(UserMsg("user", task["query"]), yield_final_msg=True):
            if isinstance(event, Msg):
                answer = event.get_text_content() or answer
        return answer

    error: str | None = None
    answer = ""
    try:
        answer = asyncio.run(_drive())
    except Exception as failure:  # 任务链断裂是评估结果，不是评估器的崩溃
        error = f"{type(failure).__name__}: {failure}"

    observed_terms: set[str] = set()
    observed_constraints: set[str] = set()
    fired: set[str] = set()
    for row in collector.events_payload():
        name, payload = row["name"], row["payload"]
        if name == SemanticEventName.ONTOLOGY_BROWSE.value:
            fired.add("browse")
            observed_terms.update(payload.get("returned_ids") or [])
        elif name == SemanticEventName.ONTOLOGY_RESOLVE.value:
            fired.add("resolve")
            observed_terms.update(payload.get("returned_terms") or [])
            observed_constraints.update(payload.get("returned_constraints") or [])

    business = tools.business_results[0] if tools.business_results else None
    expected_terms = set(task.get("expected_terms") or [])
    expected_constraints = set(task.get("expected_constraints") or [])
    outcome_ok, outcome_reason, business_required = _score_business_outcome(
        task, business=business, answer=answer,
    )
    passed = bool(
        error is None
        and fired == {"browse", "resolve"}
        and expected_terms <= observed_terms
        and expected_constraints <= observed_constraints
        and outcome_ok
    )
    return {
        "task_id": task.get("task_id", ""),
        "passed": passed,
        "status": "succeeded" if error is None else "failed",
        "error": error,
        "trace_anchor": trace_anchor,
        "tool_events": sorted(fired),
        "business_events": [BUSINESS_TOOL] if business is not None else [],
        "business_required": business_required,
        "outcome_reason": outcome_reason or None,
        "observed_terms": sorted(observed_terms),
        "observed_constraints": sorted(observed_constraints),
        "answer": answer,
    }
