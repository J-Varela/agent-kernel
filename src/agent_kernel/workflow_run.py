from typing import Annotated, ClassVar, Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from agent_kernel.outcomes import (
    BlockedOutcome,
    FailedOutcome,
    SucceededOutcome,
)

type StoredOutcome = Annotated[
    SucceededOutcome | FailedOutcome | BlockedOutcome,
    Field(discriminator="status"),
]


def execution_id(run_id: str, task_id: str) -> str:
    if not run_id or not task_id:
        raise ValueError("Run and task identifiers must not be empty")

    return f"workflow:{len(run_id)}:{run_id}:{task_id}"


class WorkflowRun(BaseModel):
    model_config: ClassVar[ConfigDict] = {
        "frozen": True,
        "strict": True,
        "extra": "forbid",
    }

    run_id: str = Field(min_length=1)
    workflow_id: str = Field(min_length=1)
    started_at: AwareDatetime

    completed_at: AwareDatetime | None = None

    outcomes: tuple[StoredOutcome, ...] | None = None

    @model_validator(mode="after")
    def validate_completion(self) -> Self:
        if (self.completed_at is None) != (self.outcomes is None):
            raise ValueError("Completion timestamp and outcomes must appear together")

        return self

    @property
    def is_completed(self) -> bool:
        return self.completed_at is not None

    def outcome_for(self, logical_task_id: str) -> StoredOutcome:
        expected = execution_id(
            self.run_id,
            logical_task_id,
        )

        for outcome in self.outcomes or ():
            if outcome.task_id == expected:
                return outcome

        raise KeyError(logical_task_id)
