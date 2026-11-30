
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, Optional

from api.job_status import TaskSpec


class ResultAckDroppedError(RuntimeError):
    """Fault injection: result committed to the ledger but Ray acknowledgment lost."""


@dataclass
class AttemptResult:
    # status: OK | TASK_FAILED | INFRA_FAILED | TIMEOUT
    status: str
    exit_code: Optional[int] = None
    output: str = ""
    node: Optional[str] = None
    node_id: Optional[str] = None
    node_ip: Optional[str] = None
    replayed: bool = False
    replayed_from: Optional[str] = None
    duration_s: float = 0.0
    detail: str = ""
    artifacts: Dict[str, dict] = field(default_factory=dict)  # path -> {sha256, size}


class Runtime(ABC):
    
    @abstractmethod
    def submit_attempt(self, attempt_id: str, task: TaskSpec,
                       result_key: Optional[str] = None, attempt_no: int = 1) -> str:
        """Submit one epoch; runtimes must reuse a committed result for result_key."""
        pass

    def poll(self, handle: str) -> Optional[AttemptResult]:
        pass
