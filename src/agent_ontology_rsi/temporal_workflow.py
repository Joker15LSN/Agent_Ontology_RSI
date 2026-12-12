"""Sandbox entry point. No application settings or database imports during replay."""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy


@workflow.defn
class EvolutionSupervisor:
    @workflow.run
    async def run(self) -> dict:
        return await workflow.execute_activity(
            "supervisor_tick",
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=2), maximum_attempts=3),
        )
