import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from agent_kernel.contracts import Task
from agent_kernel.graph import WorkflowTask
from agent_kernel.workflow import WorkflowDefinition
from agent_kernel.workflow_run_store import SQLiteWorkflowRunStore
from agent_kernel.workflow_runner import WorkflowRunner
from agent_kernel.workflow_store import SQLiteWorkflowStore


class DemoAgent:
    async def run(self, task: Task) -> str:
        if task.payload == "fail":
            raise RuntimeError("solver diverged")
        return task.payload


def main() -> None:
    with TemporaryDirectory() as directory:
        database = Path(directory) / "kernel.db"

        definition = WorkflowDefinition(
            workflow_id="experiment",
            nodes=(
                WorkflowTask(
                    task=Task(
                        task_id="solve",
                        agent_id="demo",
                        payload="fail",
                    ),
                    depends_on=(),
                ),
                WorkflowTask(
                    task=Task(
                        task_id="postprocess",
                        agent_id="demo",
                        payload="process results",
                    ),
                    depends_on=("solve",),
                ),
                WorkflowTask(
                    task=Task(
                        task_id="independent",
                        agent_id="demo",
                        payload="independent computation",
                    ),
                    depends_on=(),
                ),
            ),
        )

        SQLiteWorkflowStore(database).create(definition)

        runner = WorkflowRunner(database, {"demo": DemoAgent()})

        run = asyncio.run(
            runner.execute(
                "experiment",
                "demo-1",
                max_concurrency=2,
            )
        )

        for task_id in ("solve", "postprocess", "independent"):
            outcome = run.outcome_for(task_id)
            print(f"{task_id}: {type(outcome).__name__}")

        persisted = SQLiteWorkflowRunStore(database).get("demo-1")
        print(f"Run completed: {run.is_completed}")
        print(f"Persistence verified: {persisted == run}")


if __name__ == "__main__":
    main()
