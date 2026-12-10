import json
import unittest

from pydantic import ValidationError

from agent_ontology_rsi.offline import summarize_trace
from agent_ontology_rsi.online import generate_demo_trace


class TrajectoryContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.trajectory = generate_demo_trace()
        self.document = self.trajectory.model_dump(mode="json", by_alias=True)

    def test_demo_trace_round_trips_through_the_offline_contract(self) -> None:
        summary = summarize_trace(json.dumps(self.document))

        self.assertEqual(summary["release_bundle_id"], "R_demo")
        self.assertEqual(summary["data_snapshot"], "D_demo")
        self.assertEqual(summary["event_count"], 3)
        self.assertEqual(
            summary["events_by_name"],
            {"ontology.browse": 1, "ontology.resolve": 1, "ontology.rule_applied": 1},
        )

    def test_missing_version_anchor_is_rejected(self) -> None:
        del self.document["envelope"]["enterprise.data_snapshot"]

        with self.assertRaises(ValidationError):
            summarize_trace(json.dumps(self.document))

    def test_unknown_event_name_is_rejected(self) -> None:
        self.document["events"][0]["name"] = "ontology.unknown"

        with self.assertRaises(ValidationError):
            summarize_trace(json.dumps(self.document))

    def test_pinned_version_is_immutable(self) -> None:
        with self.assertRaises(ValidationError):
            self.trajectory.envelope.ontology_version = "O_next"
