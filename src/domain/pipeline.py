"""Lectura de un pipeline (YAML o JSON) a un JobSpec validado.

Ejemplo:

    client_request_id: build-42        # opcional, envio idempotente
    tasks:
      - id: compile
        command: make build
        inputs: ["./src:src"]          # LOCAL[:DEST], se sube al enviar
        outputs: [dist]
        env: {CC: gcc}
        resources: {cpus: 2, memory: 512MB}
        cache: false                   # opcional: ejecutar siempre (por defecto true)
      - id: test
        command: ./dist/run-tests
        deps: [compile]
        uses: ["compile:dist"]         # artefacto de una dependencia
        timeout_s: 300
        pin: ray-worker-2              # nodo Ray opcional (afinidad estricta)

Python puro: la subida de ficheros locales la inyecta el llamador (`upload`).
"""
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

import yaml

from api.job_status import ArtifactRef, FailureKind, JobSpec, Resources, RetryPolicy, TaskSpec
from domain.artifact import check_rel
from domain.artifact_error import ArtifactError
from domain.dag import validate_job
from domain.spec_error import InvalidJobSpec

# upload(local_path, dest_in_workdir) -> ArtifactRef
Uploader = Callable[[str, str], ArtifactRef]


class _PipelineLoader(yaml.SafeLoader):
    """Use YAML 1.2 boolean words so `on` remains a mapping key/string."""


# PyYAML's default YAML 1.1 resolver treats `on`, `off`, `yes` and `no` as
# booleans. In retry mappings that turns the valid key `on` into Python True.
# Copy the resolver table so this parser's compatibility rule stays local.
_PipelineLoader.yaml_implicit_resolvers = {
    initial: [(tag, pattern) for tag, pattern in resolvers
              if tag != "tag:yaml.org,2002:bool"]
    for initial, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_PipelineLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool", re.compile(r"^(?:true|false)$", re.IGNORECASE),
    list("tTfF"),
)

_JOB_KEYS = {"name", "client_request_id", "tasks"}
_TASK_KEYS = {"id", "command", "deps", "inputs", "uses", "outputs", "env",
              "timeout_s", "resources", "cache", "retry", "pin"}
_RES_KEYS = {"cpus", "memory"}
_MEM_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([kmgt]?i?b?)?\s*$", re.IGNORECASE)
_MEM_MB = {"": 1, "m": 1, "mb": 1, "mib": 1, "g": 1024, "gb": 1024, "gib": 1024,
           "t": 1024 ** 2, "tb": 1024 ** 2, "tib": 1024 ** 2}


def parse_memory(value: Any) -> int:
    """'512MB' | '2g' | 512 (entero = MB) -> MB. ValueError si no se entiende."""
    if isinstance(value, bool):
        raise ValueError(f"invalid memory: {value!r}")
    if isinstance(value, int):
        return value
    m = _MEM_RE.match(str(value))
    unit = (m.group(2) or "").lower() if m else None
    if not m or unit not in _MEM_MB:
        raise ValueError(f"invalid memory: {value!r} (use e.g. 512MB, 2g)")
    return int(float(m.group(1)) * _MEM_MB[unit])


def load_pipeline(path: str, upload: Optional[Uploader] = None) -> JobSpec:
    with open(path, encoding="utf-8") as f:
        text = f.read()
    return parse_pipeline_text(text, upload, source=path)


def parse_pipeline_text(text: str, upload: Optional[Uploader] = None,
                        source: str = "pipeline") -> JobSpec:
    """Texto YAML/JSON -> JobSpec validado (lo usa la API HTTP, que no tiene un path)."""
    try:
        doc = yaml.load(text, Loader=_PipelineLoader)
    except yaml.YAMLError as e:
        raise InvalidJobSpec([f"{source}: cannot parse file: {e}"]) from e
    return parse_pipeline(doc, upload)


def parse_pipeline(doc: Any, upload: Optional[Uploader] = None) -> JobSpec:
    """dict -> JobSpec validado. Las subidas se hacen solo si todo lo demas es valido."""
    errors: List[str] = []
    if not isinstance(doc, dict):
        raise InvalidJobSpec(["pipeline must be a mapping with a `tasks` list"])
    errors += _unknown(doc, _JOB_KEYS, "pipeline")
    raw_tasks = doc.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        errors.append("`tasks` must be a non-empty list")
        raise InvalidJobSpec(errors)

    tasks: List[TaskSpec] = []
    pending: List[Tuple[TaskSpec, str, str]] = []   # (tarea, local, dest)
    for i, raw in enumerate(raw_tasks):
        t = _parse_task(raw, i, errors, pending)
        if t:
            tasks.append(t)
    if errors:
        raise InvalidJobSpec(errors)

    name = doc.get("name", "")
    if not isinstance(name, str):
        raise InvalidJobSpec(["pipeline: `name` must be a string"])
    spec = JobSpec(tasks=tasks, name=name, client_request_id=doc.get("client_request_id"))
    validate_job(spec)

    if pending:
        if upload is None:
            raise InvalidJobSpec(["local inputs need an uploader (submit through the CLI)"])
        for task, local, dest in pending:
            task.inputs.append(upload(local, dest))
    return spec


def _unknown(d: Dict, allowed: set, where: str) -> List[str]:
    return [f"{where}: unknown field '{k}' (allowed: {', '.join(sorted(allowed))})"
            for k in d if k not in allowed]


def _str_list(v: Any, field: str, where: str, errors: List[str]) -> List[str]:
    if v is None:
        return []
    if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
        errors.append(f"{where}: `{field}` must be a list of strings")
        return []
    return list(v)


def _env_text(v: Any) -> str:
    return str(v).lower() if isinstance(v, bool) else str(v)


def _parse_task(raw: Any, i: int, errors: List[str], pending: list) -> Optional[TaskSpec]:
    if not isinstance(raw, dict):
        errors.append(f"tasks[{i}]: must be a mapping")
        return None
    where = f"task '{raw.get('id', f'#{i}')}'"
    n = len(errors)
    errors += _unknown(raw, _TASK_KEYS, where)
    for req in ("id", "command"):
        if not isinstance(raw.get(req), str):
            errors.append(f"{where}: `{req}` is required and must be a string")

    env = raw.get("env") or {}
    if not isinstance(env, dict):
        errors.append(f"{where}: `env` must be a mapping")
        env = {}
    # YAML convierte 1 / true en no-strings: se pasan a texto como lo veria un shell
    env = {str(k): _env_text(v) for k, v in env.items() if v is not None}

    res = raw.get("resources") or {}
    resources = Resources()
    if not isinstance(res, dict):
        errors.append(f"{where}: `resources` must be a mapping")
    else:
        errors += _unknown(res, _RES_KEYS, f"{where} resources")
        try:
            if "cpus" in res:
                if isinstance(res["cpus"], bool) or not isinstance(res["cpus"], (int, float)):
                    raise ValueError("resources.cpus must be a number")
                resources.cpus = float(res["cpus"])
            if "memory" in res:
                resources.memory_mb = parse_memory(res["memory"])
        except ValueError as e:
            errors.append(f"{where}: {e}")

    inputs: List[ArtifactRef] = []
    local: List[Tuple[str, str]] = []
    for item in raw.get("inputs") or []:
        if isinstance(item, dict):
            try:
                inputs.append(ArtifactRef(**item))
            except TypeError as e:
                errors.append(f"{where}: invalid input {item!r}: {e}")
        elif isinstance(item, str):
            src, _, dest = item.partition(":")
            dest = dest or src.rstrip("/").rsplit("/", 1)[-1]
            try:
                check_rel(dest)
            except ArtifactError as e:
                errors.append(f"{where}: invalid input destination '{dest}': {e}")
            local.append((src, dest))
        else:
            errors.append(f"{where}: invalid input {item!r}")

    kwargs: Dict[str, Any] = {}
    if "cache" in raw:
        if not isinstance(raw["cache"], bool):
            errors.append(f"{where}: `cache` must be true or false")
        else:
            kwargs["cache"] = raw["cache"]
    if "timeout_s" in raw:
        kwargs["timeout_s"] = raw["timeout_s"]
    retry_raw = raw.get("retry", {})
    retry = RetryPolicy()
    if not isinstance(retry_raw, dict):
        errors.append(f"{where}: `retry` must be a mapping")
    else:
        unknown_retry = _unknown(retry_raw, {"on", "max", "backoff_s"}, f"{where} retry")
        errors += unknown_retry
        try:
            on = retry_raw.get("on", [FailureKind.WORKER.value, FailureKind.NETWORK.value])
            if not isinstance(on, list):
                raise ValueError("retry.on must be a list")
            retry = RetryPolicy(
                on=[FailureKind(x) for x in on],
                max=retry_raw.get("max", 3),
                backoff_s=retry_raw.get("backoff_s", 2),
            )
            if isinstance(retry.max, bool) or not isinstance(retry.max, int) or retry.max < 0:
                raise ValueError("retry.max must be a non-negative integer")
            if isinstance(retry.backoff_s, bool) or not isinstance(retry.backoff_s, (int, float)) or retry.backoff_s < 0:
                raise ValueError("retry.backoff_s must be a non-negative number")
            retry.backoff_s = float(retry.backoff_s)
        except (ValueError, TypeError) as e:
            errors.append(f"{where}: invalid retry policy: {e}")
    if len(errors) > n:
        return None
    pin = raw.get("pin")
    if pin is not None and (not isinstance(pin, str) or not pin.strip()):
        errors.append(f"{where}: `pin` must be a non-empty Ray node name")
        return None
    task = TaskSpec(
        id=raw["id"], command=raw["command"],
        deps=_str_list(raw.get("deps"), "deps", where, errors),
        uses=_str_list(raw.get("uses"), "uses", where, errors),
        outputs=_str_list(raw.get("outputs"), "outputs", where, errors),
        env=env, inputs=inputs, resources=resources, pin=pin, **kwargs)
    task.retry = retry
    pending.extend((task, s, d) for s, d in local)
    return task
