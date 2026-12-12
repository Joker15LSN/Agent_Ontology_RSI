"""Run with the scheduler-worker image, which includes the pinned Temporal SDK."""
import importlib.util
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock


@unittest.skipUnless(importlib.util.find_spec("temporalio"), "scheduler image only")
class TemporalWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_schedule_uses_single_queue_and_skips_overlap(self):
        from temporalio.client import ScheduleOverlapPolicy
        from agent_ontology_rsi.scheduler.temporal_worker import ensure_schedule

        client = AsyncMock()
        await ensure_schedule(client, 5)
        name, schedule = client.create_schedule.await_args.args
        self.assertEqual(name, "evolution-supervisor")
        self.assertEqual(schedule.action.task_queue, "ontology-evolution")
        self.assertEqual(schedule.action.workflow, "EvolutionSupervisor")
        self.assertEqual(schedule.spec.intervals[0].every, timedelta(seconds=5))
        self.assertEqual(schedule.policy.overlap, ScheduleOverlapPolicy.SKIP)

    async def test_restart_preserves_pause_and_changes_only_when_needed(self):
        from temporalio.client import ScheduleAlreadyRunningError
        from agent_ontology_rsi.scheduler.temporal_worker import ensure_schedule, schedule_for

        handle = AsyncMock()
        client = Mock()
        client.create_schedule = AsyncMock(side_effect=ScheduleAlreadyRunningError)
        client.get_schedule_handle.return_value = handle
        await ensure_schedule(client, 5)
        update = handle.update.await_args.args[0]
        current = schedule_for(5)
        current.state.paused = True
        request = SimpleNamespace(description=SimpleNamespace(schedule=current))
        self.assertIsNone(update(request))
        current.spec.intervals = []
        self.assertTrue(update(request).schedule.state.paused)

    async def test_connection_failure_does_not_start_local_loop(self):
        from agent_ontology_rsi.scheduler.temporal_worker import ensure_schedule

        client = AsyncMock()
        client.create_schedule.side_effect = ConnectionError
        with self.assertRaises(ConnectionError):
            await ensure_schedule(client, 5)
        client.get_schedule_handle.assert_not_called()
