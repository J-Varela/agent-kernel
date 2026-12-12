from typing import ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field

from agent_kernel.contracts import TaskResult


class _Outcome(BaseModel):
    model_config: ClassVar[ConfigDict] = {
        "frozen": True,
        "strict": True,
        "extra": "forbid",
    }

    task_id: str = Field(min_length=1)


class SucceededOutcome(_Outcome):
    status: Literal["succeeded"] = "succeeded"
    result: TaskResult


class FailedOutcome(_Outcome):
    status: Literal["failed"] = "failed"
    error_type: str
    error_message: str


class BlockedOutcome(_Outcome):
    status: Literal["blocked"] = "blocked"
    blocked_by: tuple[str, ...] = Field(min_length=1)


type WorkflowOutcome = SucceededOutcome | FailedOutcome | BlockedOutcome
