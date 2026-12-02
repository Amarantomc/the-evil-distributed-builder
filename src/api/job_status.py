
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


class TaskState(str, Enum):
    PENDING = "PENDING"            # esperando a sus dependencias
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED_TASK = "FAILED_TASK"
    FAILED_INFRA = "FAILED_INFRA"
    SKIPPED = "SKIPPED"            # una dependencia fallo: nunca se ejecuto
    CACHED = "CACHED"              # no se ejecuto: se reutilizo el resultado de una ejecucion previa


TASK_TERMINAL_STATES = {
    TaskState.SUCCEEDED, TaskState.FAILED_TASK, TaskState.FAILED_INFRA, TaskState.SKIPPED,
    TaskState.CACHED,
}
# CACHED cuenta como exito: sus dependientes pueden arrancar y el job no falla por ella.
TASK_OK_STATES = {TaskState.SUCCEEDED, TaskState.CACHED}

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
    cache: bool = True                                            # False: ejecutar siempre y no cachear
    retry: "RetryPolicy" = field(default_factory=lambda: RetryPolicy())
    pin: Optional[str] = None            # Ray node hostname/address (optional hard affinity)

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
    attempt_id: Optional[str] = None
    duration_s: float = 0.0
    detail: str = ""
    exit_code: Optional[int] = None
    node_id: Optional[str] = None
    node_ip: Optional[str] = None
    task_id: Optional[str] = None
    replayed: bool = False
    replayed_from: Optional[str] = None


@dataclass
class JobSpec:
    """Un trabajo es un conjunto de tareas (`tasks`).

    Compatibilidad v1: si `tasks` esta vacio, los campos planos (command, inputs,
    outputs...) describen una unica tarea, que `as_tasks()` expone como "main".
    """
    command: str = ""
    name: str = ""                           # titulo para mostrar (opcional)
    timeout_s: int = 60
    client_request_id: Optional[str] = None  # para envios idempotentes
    inputs: List[ArtifactRef] = field(default_factory=list)       # ficheros del cliente
    input_artifacts: List[ArtifactRef] = field(default_factory=list)  # artefactos de otras tareas
    outputs: List[str] = field(default_factory=list)              # rutas a publicar
    tasks: List[TaskSpec] = field(default_factory=list)
    no_cache: bool = False                   # `ci submit --no-cache`: ninguna tarea usa la cache
    pin: Optional[str] = None                  # afinidad para el job v1 de una sola tarea

    def as_tasks(self) -> List[TaskSpec]:
        if self.tasks:
            return list(self.tasks)
        return [TaskSpec(id=DEFAULT_TASK_ID, command=self.command, timeout_s=self.timeout_s,
                         inputs=[*self.inputs, *self.input_artifacts],
                         outputs=list(self.outputs), pin=self.pin)]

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
class TaskStatus:
    """Estado de un nodo del DAG."""
    id: str
    command: str
    deps: List[str] = field(default_factory=list)
    state: TaskState = TaskState.PENDING
    failure_kind: FailureKind = FailureKind.NONE
    exit_code: Optional[int] = None
    node: Optional[str] = None
    attempts: int = 0
    attempt_history: List[AttemptRecord] = field(default_factory=list)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    duration_s: Optional[float] = None   # lo que tardo el comando en el worker (sin cola)
    detail: str = ""
    artifacts: Dict[str, Dict] = field(default_factory=dict)  # path -> {sha256, size}
    log_sha256: Optional[str] = None     # log final guardado como blob (dura mas que el log en vivo)
    log_truncated: bool = False          # la salida se paso del limite y se corto
    cache_key: Optional[str] = None      # sha256 de lo que determina el resultado; None si no se cachea
    cached_from: Optional[str] = None    # "job/tarea" cuyo resultado se reutilizo (solo en CACHED)

    def to_dict(self) -> Dict:
        d = asdict(self)
        d["state"] = self.state.value
        d["failure_kind"] = self.failure_kind.value
        d["attempt_history"] = [dict(asdict(a), cause=a.cause.value) for a in self.attempt_history]
        return d

    @staticmethod
    def from_dict(d: Dict) -> "TaskStatus":
        d = dict(d)
        d["state"] = TaskState(d["state"])
        d["failure_kind"] = FailureKind(d["failure_kind"])
        d["attempt_history"] = [
            AttemptRecord(**{**a, "cause": FailureKind(a["cause"])})
            for a in d.get("attempt_history", [])
        ]
        return TaskStatus(**d)


@dataclass
class JobStatus:
    """Estado de un job. Los campos planos (task_id, exit_code, node...) reflejan la
    unica tarea de un job v1; en un DAG el detalle esta en `tasks`."""
    job_id: str
    state: JobState
    command: str
    name: str = ""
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
    tasks: List[TaskStatus] = field(default_factory=list)
    cache_hits: int = 0      # tareas resueltas desde la cache
    cache_misses: int = 0    # tareas con cache activa que hubo que ejecutar

    def to_dict(self) -> Dict:
        d = asdict(self)
        d["state"] = self.state.value
        d["failure_kind"] = self.failure_kind.value
        d["attempts"] = [dict(asdict(a), cause=a.cause.value) for a in self.attempts]
        d["tasks"] = [t.to_dict() for t in self.tasks]
        return d

    @staticmethod
    def from_dict(d: Dict) -> "JobStatus":
        d = dict(d)
        d["state"] = JobState(d["state"])
        d["failure_kind"] = FailureKind(d["failure_kind"])
        d["attempts"] = [
            AttemptRecord(**{**a, "cause": FailureKind(a["cause"])})
            for a in d.get("attempts", []) if isinstance(a, dict)
        ]
        d["tasks"] = [TaskStatus.from_dict(t) for t in d.get("tasks", [])]
        return JobStatus(**d)


class JobNotFound(KeyError):
    pass


class ArtifactNotFound(KeyError):
    pass
