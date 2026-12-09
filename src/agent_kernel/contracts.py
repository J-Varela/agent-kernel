from pydantic import BaseModel, ConfigDict, Field


class Task(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True)

    task_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    payload: str


class TaskResult(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True)

    task_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    output: str
