from collections.abc import Mapping, Sequence
from pathlib import Path

from agent_kernel.agents import Agent
from agent_kernel.contracts import Task
from agent_kernel.engine import Orchestrator, UnknownAgentError
from agent_kernel.graph import WorkflowTask
from agent_kernel.lifecycle import TaskStatus
from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
    WorkflowOutcome,
)
from agent_kernel.scheduler import execute_workflow_outcomes
from agent_kernel.sqlite_store import SQLiteExecutionStore
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_run import WorkflowRun, execution_id
from agent_kernel.workflow_run_store import SQLiteWorkflowRunStore
from agent_kernel.workflow_store import SQLiteWorkflowStore


def materialize_run_tasks(
    definition: WorkflowDefinition,
    run_id: str,
) -> tuple[WorkflowTask, ...]:
    if not run_id:
        raise ValueError("Run ID must not be empty")

    return tuple(
        WorkflowTask(
            task=Task(
                task_id=execution_id(
                    run_id,
                    node.task.task_id,
                ),
                agent_id=node.task.agent_id,
                payload=node.task.payload,
            ),
            depends_on=tuple(
                execution_id(run_id, dependency) for dependency in node.depends_on
            ),
        )
        for node in definition.nodes
    )


class WorkflowRunner:
    def __init__(
        self,
        path: str | Path,
        agents: Mapping[str, Agent],
    ) -> None:
        self._workflows = SQLiteWorkflowStore(path)
        self._runs = SQLiteWorkflowRunStore(path)
        self._executions = SQLiteExecutionStore(path)

        self._engine = Orchestrator(
            agents,
            store=self._executions,
        )

    def _verify_execution_history(
        self,
        nodes: Sequence[WorkflowTask],
        outcomes: Mapping[str, WorkflowOutcome],
    ) -> None:
        expected_agents = {node.task.task_id: node.task.agent_id for node in nodes}

        for outcome in outcomes.values():
            task_id = outcome.task_id

            try:
                record = self._executions.get(task_id)

            except KeyError as exc:
                if isinstance(outcome, BlockedOutcome):
                    continue

                if (
                    isinstance(outcome, FailedOutcome)
                    and outcome.error_type == UnknownAgentError.__name__
                ):
                    continue

                raise RuntimeError(f"Missing execution history: {task_id}") from exc

            if isinstance(outcome, BlockedOutcome):
                raise RuntimeError(f"Blocked task has execution history: {task_id}")

            expected_status = (
                TaskStatus.SUCCEEDED
                if isinstance(outcome, SucceededOutcome)
                else TaskStatus.FAILED
            )

            if (
                record.status != expected_status
                or record.agent_id != expected_agents[task_id]
            ):
                raise RuntimeError(f"Execution history mismatch: {task_id}")

    async def execute(
        self,
        workflow_id: str,
        run_id: str,
        *,
        max_concurrency: int = 4,
    ) -> WorkflowRun:
        if (
            isinstance(max_concurrency, bool)
            or not isinstance(max_concurrency, int)
            or max_concurrency < 1
        ):
            raise ValueError("max_concurrency must be a positive integer")

        # Load and materialize the computational plan.
        definition = self._workflows.get(workflow_id)

        nodes = materialize_run_tasks(
            definition,
            run_id,
        )

        # Reserve the run before dispatching any work.
        self._runs.create(run_id, workflow_id)

        # Execute using the existing dependency scheduler.
        outcomes = await execute_workflow_outcomes(
            self._engine,
            nodes,
            max_concurrency=max_concurrency,
        )

        # Confirm that outcomes agree with durable history.
        self._verify_execution_history(nodes, outcomes)

        # Atomically finalize and persist the run.
        return self._runs.complete(
            run_id,
            tuple(outcomes.values()),
        )
