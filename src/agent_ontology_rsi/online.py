from hashlib import sha256

from .contracts import (
    ReleaseBundle,
    SemanticEvent,
    SemanticEventName,
    TraceEnvelope,
    Trajectory,
)


def generate_demo_trace() -> Trajectory:
    """Exercise the session and telemetry contracts with synthetic data."""
    bundle = ReleaseBundle(
        release_bundle_id="R_demo",
        ontology_version="O_demo",
        harness_version="H_demo",
        model_version="M_demo",
    )
    scope_digest = sha256(b"synthetic-demo-scope").hexdigest()
    envelope = TraceEnvelope(
        **bundle.model_dump(),
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        retrieval_index_version="I_demo",
        tool_registry_version="T_demo",
        data_snapshot="D_demo",
        evaluation_version="E_demo",
        user_scope_hash=f"sha256:{scope_digest}",
    )
    return Trajectory(
        envelope=envelope,
        events=[
            SemanticEvent(
                name=SemanticEventName.ONTOLOGY_BROWSE,
                payload={
                    "query": "合同额",
                    "returned_ids": ["term:metric:contract_amount"],
                    "scores": [1.0],
                    "latency_ms": 0,
                    "empty_hit": False,
                },
            ),
            SemanticEvent(
                name=SemanticEventName.ONTOLOGY_RESOLVE,
                payload={
                    "concept_ids": ["term:metric:contract_amount"],
                    "returned_mappings": ["map:demo_contract_amount"],
                    "returned_constraints": ["rule:demo_signed_contracts"],
                    "track_breakdown": {"authoritative": 1, "adaptive": 0},
                },
            ),
            SemanticEvent(
                name=SemanticEventName.ONTOLOGY_RULE_APPLIED,
                payload={
                    "constraint_id": "rule:demo_signed_contracts",
                    "applied": True,
                    "violation_detail": None,
                },
            ),
        ],
    )
