from collections.abc import Mapping

from agent_kernel.agents import Agent
from agent_kernel.contracts import Task, TaskResult


class UnknownAgentError(LookupError):
    pass


class Orchestrator:
    def __init__(self, agents: Mapping[str, Agent]) -> None:
        self._agents = dict(agents)

    async def execute(self, task: Task) -> TaskResult:
        try:
            agent = self._agents[task.agent_id]
        except KeyError as exc:
            raise UnknownAgentError(task.agent_id) from exc

        output = await agent.run(task)

        return TaskResult(
            task_id=task.task_id,
            agent_id=task.agent_id,
            output=output,
        )
