from collections import Counter

from pydantic import JsonValue

from .contracts import Trajectory


def summarize_trace(document: str) -> dict[str, JsonValue]:
    """Validate a serialized trajectory and count its semantic events."""
    trajectory = Trajectory.model_validate_json(document, by_alias=True, by_name=False)
    counts = Counter(event.name.value for event in trajectory.events)
    return {
        "trace_id": trajectory.envelope.trace_id,
        "release_bundle_id": trajectory.envelope.release_bundle_id,
        "data_snapshot": trajectory.envelope.data_snapshot,
        "event_count": len(trajectory.events),
        "events_by_name": dict(sorted(counts.items())),
    }
