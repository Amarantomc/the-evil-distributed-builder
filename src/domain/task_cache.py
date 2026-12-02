"""Cache de tareas por contenido. Python puro.

La clave de una tarea es el SHA-256 de todo lo que puede cambiar su resultado:
comando, entorno, recursos, hashes de las entradas y la identidad de lo que consume de sus
dependencias. Mismo texto -> misma clave, en cualquier job; el id de la tarea NO entra, asi
dos tareas identicas (en el mismo job o en otro) comparten resultado.

Solo se guardan resultados SUCCEEDED: un fallo puede ser transitorio (red, nodo caido) y
cachearlo congelaria el error.
"""
import hashlib
import json
from dataclasses import dataclass, field
from typing import Dict, Optional

from api.job_status import TaskSpec, TaskStatus


@dataclass
class CacheEntry:
    exit_code: Optional[int]
    output: str
    node: Optional[str]
    artifacts: Dict[str, dict]            # path -> {sha256, size}
    log_sha256: Optional[str]
    log_truncated: bool
    origin: str                           # "job/tarea" que la produjo

    def blob_hashes(self):
        hs = [a["sha256"] for a in self.artifacts.values()]
        return hs + ([self.log_sha256] if self.log_sha256 else [])


def dep_token(dep: TaskStatus) -> str:
    """Que aporta una dependencia a la clave de sus dependientes.

    Si la dep es cacheable, su propia clave (asi cambiar un fichero aguas arriba invalida
    en cascada sin esperar a ver sus salidas). Si no (`cache: false`, `--no-cache`), su clave
    no dice nada del contenido que produjo esta vez, asi que se usan los hashes reales de
    sus artefactos: una tarea no determinista no puede dar hits falsos a quien la consume.
    """
    if dep.cache_key:
        return "key:" + dep.cache_key
    arts = sorted((p, a["sha256"]) for p, a in dep.artifacts.items())
    return "out:" + hashlib.sha256(json.dumps(arts).encode()).hexdigest()


def cache_key(task: TaskSpec, deps: Dict[str, TaskStatus]) -> str:
    tokens = {d: dep_token(deps[d]) for d in task.deps}
    payload = {
        "command": task.command,
        "env": sorted(task.env.items()),
        "resources": [task.resources.cpus, task.resources.memory_mb],
        "inputs": sorted((a.path, a.sha256) for a in task.inputs),
        "outputs": sorted(task.outputs),
        "deps": sorted(tokens.values()),
        "uses": sorted((tokens[u.partition(":")[0]], u.partition(":")[2]) for u in task.uses),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


@dataclass
class TaskCache:
    entries: Dict[str, CacheEntry] = field(default_factory=dict)

    def get(self, key: str) -> Optional[CacheEntry]:
        return self.entries.get(key)

    def put(self, key: str, entry: CacheEntry) -> None:
        self.entries[key] = entry

    def drop(self, key: str) -> None:
        self.entries.pop(key, None)
