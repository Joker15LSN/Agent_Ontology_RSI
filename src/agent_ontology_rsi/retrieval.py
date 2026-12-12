"""The one definition of what a bound ``ontology_retrieval`` policy leaves in a read.

The policy has two consumers and they must not disagree about the answer:

* :class:`~agent_ontology_rsi.kernel.middlewares.RetrievalPolicy` enforces it on the
  tool result the model is handed, which is the seam ``manifest.json`` registers;
* :class:`~agent_ontology_rsi.tools.DemoTools` reports it on the ``ontology.browse``
  semantic event, because a trajectory that lists ids the run never saw would make the
  attribution layer (§4.2 R3) judge a recall that the retrieval floor already dropped.

Keeping the rule in one pure function is what lets both sites stay honest.  The function
is deliberately **idempotent**: re-applying it to an already trimmed payload reproduces the
same result and preserves ``returned_before_trim``, so the enforcing middleware can re-run it
defensively without rewriting the honest count the tool recorded.

This module sits at the package root on purpose: ``tools`` is imported *by* the kernel, so
neither side may reach into the other to share this rule.
"""

from __future__ import annotations

from typing import Any, Mapping


def apply_retrieval_policy(payload: Mapping[str, Any], policy: Mapping[str, Any]) -> dict[str, Any]:
    """Trim one ``browse_terms`` result to ``top_k`` / ``score_floor`` and say what was dropped.

    A payload without a ``returned_ids`` list (another store's shape, an error result) is
    returned unchanged: the policy bounds recall, it does not invent a result.
    """
    out = dict(payload)
    ids = out.get("returned_ids")
    if not isinstance(ids, list):
        return out
    top_k = int(policy.get("top_k") or 0)
    floor = float(policy.get("score_floor") or 0.0)
    scores = out.get("scores") if isinstance(out.get("scores"), list) else []
    pairs = list(zip(ids, scores))
    kept = [pair for pair in pairs if float(pair[1] or 0) >= floor][: max(top_k, 1)]
    prior = out.get("retrieval_policy") if isinstance(out.get("retrieval_policy"), Mapping) else {}
    out.update(
        {
            "returned_ids": [str(item[0]) for item in kept],
            "scores": [item[1] for item in kept],
            # 空命中要看模型真正拿到什么，而不是数据面原始命中了几条。
            "empty_hit": not kept,
            "retrieval_policy": {
                "top_k": top_k,
                "score_floor": floor,
                "max_hops": int(policy.get("max_hops") or 1),
                "fusion": str(policy.get("fusion") or ""),
                # 裁切前的条数只在第一次装配时取得到：重复施加同一策略要原样保留这个事实。
                "returned_before_trim": int(prior.get("returned_before_trim") or len(pairs)),
            },
        }
    )
    return out


__all__ = ["apply_retrieval_policy"]
