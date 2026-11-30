
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, Optional

from api.job_status import TaskSpec


@dataclass
class AttemptResult:
    # status: OK | TASK_FAILED | INFRA_FAILED | TIMEOUT
    status: str
    exit_code: Optional[int] = None
    output: str = ""
    node: Optional[str] = None
    node_id: Optional[str] = None
    node_ip: Optional[str] = None
    duration_s: float = 0.0
    detail: str = ""
    artifacts: Dict[str, dict] = field(default_factory=dict)  # path -> {sha256, size}


class Runtime(ABC):
    
    @abstractmethod
    def submit_attempt(self, attempt_id: str, task: TaskSpec) -> str:
         pass

    def poll(self, handle: str) -> Optional[AttemptResult]:
        pass
