"""Temporal drives the cadence. Business time, approvals and effects stay in PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio import activity

from ..temporal_workflow import EvolutionSupervisor


TASK_QUEUE = "ontology-evolution"
SCHEDULE_ID = "evolution-supervisor"


def schedule_for(interval: float):
    from temporalio.client import (
        Schedule, ScheduleActionStartWorkflow, ScheduleIntervalSpec, ScheduleOverlapPolicy,
        SchedulePolicy, ScheduleSpec,
    )

    if interval < 1:
        raise ValueError("Temporal schedule interval must be at least one second")
    return Schedule(
        action=ScheduleActionStartWorkflow(
            EvolutionSupervisor.run, id=SCHEDULE_ID, task_queue=TASK_QUEUE,
            execution_timeout=timedelta(minutes=2),
        ),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=interval))]),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP, catchup_window=timedelta(seconds=15)),
    )


async def ensure_schedule(client, interval: float) -> None:
    from temporalio.client import ScheduleAlreadyRunningError, ScheduleUpdate

    desired = schedule_for(interval)
    try:
        await client.create_schedule(SCHEDULE_ID, desired)
    except ScheduleAlreadyRunningError:
        # A restart must preserve pause state and must not trigger a second run.
        def reconcile(update):
            current = update.description.schedule
            if current.spec.intervals == desired.spec.intervals and current.action.task_queue == TASK_QUEUE:
                return None
            desired.state = current.state
            return ScheduleUpdate(schedule=desired)

        await client.get_schedule_handle(SCHEDULE_ID).update(reconcile)


async def serve(settings, ledger, *, interval: float) -> None:
    import os
    from pathlib import Path

    from temporalio.client import Client
    from temporalio.worker import Worker

    from . import supervisor

    if settings.store_backend != "postgres":
        raise RuntimeError("Temporal requires the persistent scheduler ledger")
    heartbeat = Path("/tmp/supervisor-tick")
    heartbeat.unlink(missing_ok=True)
    client = await Client.connect(os.environ["TEMPORAL_ADDRESS"])

    @activity.defn(name="supervisor_tick")
    def supervisor_tick() -> dict:
        # No DSNs, credentials, prompts or individual answers cross the Temporal boundary.
        with ledger.tick_lock():
            result = supervisor.tick(settings, ledger)
        heartbeat.touch()
        summary = {key: result[key] for key in ("tick_at", "claimed", "abandoned", "queue")}
        print(f"[scheduler-worker] workflow={activity.info().workflow_id} {summary}", flush=True)
        return summary

    with ThreadPoolExecutor(max_workers=1) as executor:
        worker = Worker(
            client, task_queue=TASK_QUEUE, workflows=[EvolutionSupervisor],
            activities=[supervisor_tick], activity_executor=executor, max_concurrent_activities=1,
        )
        await ensure_schedule(client, interval)
        await worker.run()
