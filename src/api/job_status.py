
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

DEFAULT_TASK_ID = "main"  # id de la tarea de un job v1 (sin `tasks`)

class FailureKind(str, Enum):
    NONE = "NONE"
    TASK = "TASK"
    WORKER = "WORKER"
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
class Resources:
    """Recursos que la tarea necesita reservados en el worker."""
    cpus: float = 1.0
    memory_mb: int = 0     # 0 = sin reserva de memoria

    @staticmethod
    def from_dict(d: Dict) -> "Resources":
        return Resources(**d)


@dataclass
class TaskSpec:
    """Un nodo del DAG: un comando con sus dependencias, entradas, salidas y recursos."""
    id: str
    command: str
    deps: List[str] = field(default_factory=list)                 # ids que deben terminar antes
    inputs: List[ArtifactRef] = field(default_factory=list)       # ficheros del cliente
    uses: List[str] = field(default_factory=list)                 # "task_id:ruta" de una dependencia
    outputs: List[str] = field(default_factory=list)              # rutas a publicar
    env: Dict[str, str] = field(default_factory=dict)
    timeout_s: int = 60
    resources: Resources = field(default_factory=Resources)
    retry: "RetryPolicy" = field(default_factory=lambda: RetryPolicy())

    @staticmethod
    def from_dict(d: Dict) -> "TaskSpec":
        d = dict(d)
        d["inputs"] = [ArtifactRef(**x) for x in d.get("inputs", [])]
        d["resources"] = Resources.from_dict(d.get("resources", {}))
        d["retry"] = RetryPolicy.from_dict(d.get("retry", {}))
        return TaskSpec(**d)


@dataclass
class RetryPolicy:
    """max is the number of retries after the initial attempt."""
    on: List[FailureKind] = field(default_factory=lambda: [FailureKind.WORKER, FailureKind.NETWORK])
    max: int = 3
    backoff_s: float = 2.0

    @staticmethod
    def from_dict(d: Dict) -> "RetryPolicy":
        d = dict(d)
        d["on"] = [FailureKind(x) for x in d.get("on", [FailureKind.WORKER, FailureKind.NETWORK])]
        return RetryPolicy(**d)


@dataclass
class AttemptRecord:
    attempt: int
    node: Optional[str]
    cause: FailureKind
    duration_s: float = 0.0
    detail: str = ""
    exit_code: Optional[int] = None
    node_id: Optional[str] = None
    node_ip: Optional[str] = None


@dataclass
class JobSpec:
    """Un trabajo es un conjunto de tareas (`tasks`).

    Compatibilidad v1: si `tasks` esta vacio, los campos planos (command, inputs,
    outputs...) describen una unica tarea, que `as_tasks()` expone como "main".
    """
    command: str = ""
    timeout_s: int = 60
    client_request_id: Optional[str] = None  # para envios idempotentes
    inputs: List[ArtifactRef] = field(default_factory=list)       # ficheros del cliente
    input_artifacts: List[ArtifactRef] = field(default_factory=list)  # artefactos de otras tareas
    outputs: List[str] = field(default_factory=list)              # rutas a publicar
    tasks: List[TaskSpec] = field(default_factory=list)

    def as_tasks(self) -> List[TaskSpec]:
        if self.tasks:
            return list(self.tasks)
        return [TaskSpec(id=DEFAULT_TASK_ID, command=self.command, timeout_s=self.timeout_s,
                         inputs=[*self.inputs, *self.input_artifacts],
                         outputs=list(self.outputs))]

    @staticmethod
    def from_dict(d: Dict) -> "JobSpec":
        d = dict(d)
        d["inputs"] = [ArtifactRef(**x) for x in d.get("inputs", [])]
        d["input_artifacts"] = [ArtifactRef(**x) for x in d.get("input_artifacts", [])]
        d["tasks"] = [TaskSpec.from_dict(x) for x in d.get("tasks", [])]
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
    retrying: bool = False
    exit_code: Optional[int] = None
    node: Optional[str] = None
    attempts: List[AttemptRecord] = field(default_factory=list)
    submitted_at: float = 0.0
    finished_at: Optional[float] = None
    detail: str = ""
    artifacts: Dict[str, Dict] = field(default_factory=dict)  # path -> {sha256, size}
    def to_dict(self) -> Dict:
        d = asdict(self)
        d["state"] = self.state.value
        d["failure_kind"] = self.failure_kind.value
        d["attempts"] = [dict(asdict(a), cause=a.cause.value) for a in self.attempts]
        return d
    


class JobNotFound(KeyError):
    pass


class ArtifactNotFound(KeyError):
    pass
