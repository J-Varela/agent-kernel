from typing import Protocol

from agent_kernel.contracts import Task


class Agent(Protocol):
    async def run(self, task: Task) -> str: ...
