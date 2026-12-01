"""Validacion de un JobSpec y orden topologico de su DAG. Python puro.

* `validate_job` devuelve las tareas ya validadas y en orden topologico, o lanza
  InvalidJobSpec con TODOS los errores (no solo el primero).
* El orden es determinista: entre tareas listas a la vez se respeta el orden de
  declaracion, asi el mismo YAML produce siempre el mismo plan.
"""
import heapq
import re
from typing import Dict, List, Optional

from api.job_status import FailureKind, JobSpec, TaskSpec
from domain.artifact import check_rel
from domain.artifact_error import ArtifactError
from domain.spec_error import InvalidJobSpec

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_job(spec: JobSpec) -> List[TaskSpec]:
    """Valida el spec y devuelve sus tareas en orden topologico."""
    errors: List[str] = []
    if spec.tasks and (spec.command or spec.inputs or spec.input_artifacts or spec.outputs or spec.pin):
        errors.append("use either `tasks` or the single-command fields, not both")
    tasks = spec.as_tasks()
    errors += _validate_tasks(tasks)
    if errors:
        raise InvalidJobSpec(errors)
    return topological_order(tasks)


def _validate_tasks(tasks: List[TaskSpec]) -> List[str]:
    errors: List[str] = []
    by_id: Dict[str, TaskSpec] = {}
    for t in tasks:
        if not isinstance(t.id, str) or not _ID_RE.match(t.id):
            errors.append(f"invalid task id {t.id!r} (letters, digits, '_', '-', '.'; max 64)")
        elif t.id in by_id:
            errors.append(f"duplicate task id: {t.id}")
        else:
            by_id[t.id] = t

    for t in tasks:
        errors += _validate_task(t, by_id)

    if not errors:  # el ciclo solo tiene sentido si todas las deps existen
        cycle = find_cycle(tasks)
        if cycle:
            errors.append("dependency cycle: " + " -> ".join(cycle)
                          + " (each task depends on the next one)")
    return errors


def _validate_task(t: TaskSpec, by_id: Dict[str, TaskSpec]) -> List[str]:
    e: List[str] = []
    where = f"task '{t.id}'"
    if not t.command or not t.command.strip():
        e.append(f"{where}: empty command")
    if not isinstance(t.timeout_s, int) or isinstance(t.timeout_s, bool) or t.timeout_s <= 0:
        e.append(f"{where}: timeout_s must be a positive integer")
    if t.resources.cpus <= 0:
        e.append(f"{where}: resources.cpus must be > 0")
    if t.resources.memory_mb < 0:
        e.append(f"{where}: resources.memory must be >= 0")
    if t.pin is not None and (not isinstance(t.pin, str) or not t.pin.strip()):
        e.append(f"{where}: pin must be a non-empty Ray node name")
    if not isinstance(t.retry.max, int) or isinstance(t.retry.max, bool) or t.retry.max < 0:
        e.append(f"{where}: retry.max must be a non-negative integer")
    if not isinstance(t.retry.backoff_s, (int, float)) or isinstance(t.retry.backoff_s, bool) or t.retry.backoff_s < 0:
        e.append(f"{where}: retry.backoff_s must be a non-negative number")
    if any(not isinstance(kind, FailureKind) for kind in t.retry.on):
        e.append(f"{where}: retry.on contains an unknown failure kind")

    seen = set()
    for d in t.deps:
        if d == t.id:
            e.append(f"{where}: depends on itself")
        elif d not in by_id:
            e.append(f"{where}: unknown dependency '{d}'")
        elif d in seen:
            e.append(f"{where}: duplicate dependency '{d}'")
        seen.add(d)

    for o in t.outputs:
        err = _bad_path(o)
        if err:
            e.append(f"{where}: invalid output '{o}': {err}")
    for k, v in t.env.items():
        if not _ENV_RE.match(str(k)):
            e.append(f"{where}: invalid env name '{k}'")
        if not isinstance(v, str):
            e.append(f"{where}: env '{k}' must be a string")

    for u in t.uses:
        src, sep, path = u.partition(":")
        if not sep or not path:
            e.append(f"{where}: `uses` expects TASK:PATH, got '{u}'")
        elif src not in t.deps:
            e.append(f"{where}: uses '{u}' but '{src}' is not in its deps")
        elif src in by_id and _norm(path) not in {_norm(o) for o in by_id[src].outputs}:
            e.append(f"{where}: uses '{u}' but task '{src}' does not declare that output")
    return e


def _norm(path: str) -> Optional[str]:
    try:
        return check_rel(path)
    except ArtifactError:
        return None


def _bad_path(path: str) -> Optional[str]:
    try:
        check_rel(path)
    except ArtifactError as ex:
        return str(ex)
    return None


def topological_order(tasks: List[TaskSpec]) -> List[TaskSpec]:
    """Orden de Kahn estable. Lanza InvalidJobSpec si hay un ciclo."""
    index = {t.id: i for i, t in enumerate(tasks)}
    pending = {t.id: len(set(t.deps)) for t in tasks}
    children: Dict[str, List[str]] = {t.id: [] for t in tasks}
    for t in tasks:
        for d in set(t.deps):
            children[d].append(t.id)

    ready = [index[i] for i, n in pending.items() if n == 0]
    heapq.heapify(ready)
    order: List[TaskSpec] = []
    while ready:
        t = tasks[heapq.heappop(ready)]
        order.append(t)
        for c in children[t.id]:
            pending[c] -= 1
            if pending[c] == 0:
                heapq.heappush(ready, index[c])

    if len(order) != len(tasks):
        cycle = find_cycle(tasks)
        raise InvalidJobSpec(["dependency cycle: " + " -> ".join(cycle or [])
                              + " (each task depends on the next one)"])
    return order


def find_cycle(tasks: List[TaskSpec]) -> Optional[List[str]]:
    """Devuelve un ciclo concreto [a, b, ..., a] o None. Asume deps existentes."""
    deps = {t.id: list(t.deps) for t in tasks}
    state: Dict[str, int] = {}   # 1 = en la pila, 2 = terminado

    def visit(node: str, path: List[str]) -> Optional[List[str]]:
        state[node] = 1
        path.append(node)
        for d in deps.get(node, []):
            if d not in deps:
                continue
            if state.get(d) == 1:
                return path[path.index(d):] + [d]
            if d not in state:
                found = visit(d, path)
                if found:
                    return found
        path.pop()
        state[node] = 2
        return None

    for t in tasks:
        if t.id not in state:
            found = visit(t.id, [])
            if found:
                return found
    return None
