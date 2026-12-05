"""Task identity and lifecycle rules for Forge's first execution milestone."""

from dataclasses import dataclass, field, replace
from enum import Enum
from uuid import UUID, uuid4


class TaskState(str, Enum):
    QUEUED = "queued"
    PROVISIONING = "provisioning"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


_ALLOWED_TRANSITIONS = {
    TaskState.QUEUED: frozenset({TaskState.PROVISIONING, TaskState.CANCELLED}),
    TaskState.PROVISIONING: frozenset({TaskState.RUNNING, TaskState.FAILED, TaskState.CANCELLED}),
    TaskState.RUNNING: frozenset({TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELLED}),
    TaskState.COMPLETED: frozenset(),
    TaskState.FAILED: frozenset(),
    TaskState.CANCELLED: frozenset(),
}


class InvalidTaskTransition(ValueError):
    """The current task state does not allow the requested transition."""

    def __init__(self, current: TaskState, target: TaskState) -> None:
        self.current = current
        self.target = target
        super().__init__(f"Cannot transition task from {current.value} to {target.value}")


@dataclass(frozen=True)
class Task:
    id: UUID = field(default_factory=uuid4)
    state: TaskState = TaskState.QUEUED

    def __post_init__(self) -> None:
        if not isinstance(self.state, TaskState):
            raise TypeError("state must be a TaskState")

    def transition_to(self, target: TaskState) -> "Task":
        if not isinstance(target, TaskState):
            raise TypeError("target must be a TaskState")
        if target not in _ALLOWED_TRANSITIONS[self.state]:
            raise InvalidTaskTransition(self.state, target)
        return replace(self, state=target)
