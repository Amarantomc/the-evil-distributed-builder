
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List, Optional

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
    log_sha256: Optional[str] = None
    log_truncated: bool = False


@dataclass
class LogPart:
    lines: List[str]
    next_offset: int


class Runtime(ABC):
    
    @abstractmethod
    def submit_attempt(self, attempt_id: str, task: TaskSpec,
                       result_key: Optional[str] = None, attempt_no: int = 1) -> str:
        """Submit one epoch; runtimes must reuse a committed result for result_key."""
        pass

    def poll(self, handle: str) -> Optional[AttemptResult]:
        pass

    def read_log(self, handle: str, from_offset: int = 0) -> Optional[LogPart]:
        """Lineas que el intento lleva escritas (en vivo). None si el runtime no lo ofrece."""
        return None

    def drop_log(self, handle: str) -> None:
        """El intento termino y su log final ya esta guardado: liberar el en vivo."""

    def blobs_available(self, hashes: List[str]) -> bool:
        """Todos esos blobs siguen en el almacen. Una entrada de cache cuyos artefactos se
        perdieron no sirve; los runtimes sin almacen no pueden saberlo y asumen que si."""
        return True
