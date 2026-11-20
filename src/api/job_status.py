
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Dict, List, Optional


class JobState(str, Enum):
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED_TASK = "FAILED_TASK"      
    FAILED_INFRA = "FAILED_INFRA"    
    CANCELLED = "CANCELLED"         


TERMINAL_STATES = {
    JobState.SUCCEEDED, JobState.FAILED_TASK, JobState.FAILED_INFRA, JobState.CANCELLED,
}

DEFAULT_TASK_ID = "main"  # hasta que exista el DAG, cada job tiene una unica tarea

class FailureKind(str, Enum):
    NONE = "NONE"
    TASK = "TASK"
    INFRA = "INFRA"
    NETWORK = "NETWORK"   
    TIMEOUT = "TIMEOUT"


@dataclass
class ArtifactRef:
    """Referencia a un blob (tar) en el almacen de artefactos, por contenido."""
    path: str          # ruta relativa dentro del workdir de la tarea
    sha256: str
    size: int = 0

@dataclass
class JobSpec:
    command: str
    timeout_s: int = 60
    client_request_id: Optional[str] = None  # para envios idempotentes
    inputs: List[ArtifactRef] = field(default_factory=list)       # ficheros del cliente
    input_artifacts: List[ArtifactRef] = field(default_factory=list)  # artefactos de otras tareas
    outputs: List[str] = field(default_factory=list)              # rutas a publicar

    @staticmethod
    def from_dict(d: Dict) -> "JobSpec":
        d = dict(d)
        d["inputs"] = [ArtifactRef(**x) for x in d.get("inputs", [])]
        d["input_artifacts"] = [ArtifactRef(**x) for x in d.get("input_artifacts", [])]
        return JobSpec(**d)

class JobNotFound(KeyError):
    pass


@dataclass
class JobStatus:
    job_id: str
    state: JobState
    command: str
    task_id: str = DEFAULT_TASK_ID
    failure_kind: FailureKind = FailureKind.NONE
    exit_code: Optional[int] = None
    node: Optional[str] = None
    attempts: int = 1
    submitted_at: float = 0.0
    finished_at: Optional[float] = None
    detail: str = ""
    artifacts: Dict[str, Dict] = field(default_factory=dict)  # path -> {sha256, size}
    def to_dict(self) -> Dict:
        d = asdict(self)
        d["state"] = self.state.value
        d["failure_kind"] = self.failure_kind.value
        return d
    


class JobNotFound(KeyError):
    pass


class ArtifactNotFound(KeyError):
    pass