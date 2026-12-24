from typing import ClassVar, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from agent_kernel.graph import WorkflowTask, topological_order


class WorkflowDefinition(BaseModel):
    model_config: ClassVar[ConfigDict] = {
        "frozen": True,
        "strict": True,
        "extra": "forbid",
    }

    workflow_id: str = Field(min_length=1)
    nodes: tuple[WorkflowTask, ...] = ()

    @model_validator(mode="after")
    def validate_graph(self) -> Self:
        topological_order(self.nodes)
        return self
