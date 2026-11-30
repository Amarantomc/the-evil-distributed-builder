
import os
from typing import Dict, Optional
from api.job_status import TaskSpec
from domain.i_runtime import AttemptResult, LogPart, Runtime
import ray
from ray_runtime.executor import run_attempt
from ray_runtime.log_store import LogStoreActor
from ray_runtime.error_mapping import map_exception

class RayRuntime (Runtime):
    def __init__(self):
        self._refs: Dict[str, "ray.ObjectRef"] = {}
        self._logs = LogStoreActor.remote()
        self._max_retries = int(os.environ.get("CI_RAY_MAX_RETRIES", "0"))

    def submit_attempt(self, attempt_id: str, task: TaskSpec) -> str:
        opts = {"num_cpus": task.resources.cpus, "max_retries": self._max_retries}
        if task.resources.memory_mb:
            opts["memory"] = task.resources.memory_mb * 1024 * 1024   # Ray usa bytes
        hashes = [a.sha256 for a in task.inputs]
        ref = run_attempt.options(**opts).remote(
            task.command, task.timeout_s, attempt_id, hashes, list(task.outputs),
            dict(task.env), self._logs)
        self._refs[attempt_id] = ref
        return attempt_id

    def poll(self, handle: str) -> Optional[AttemptResult]:
        ref = self._refs[handle]
        ready, _ = ray.wait([ref], timeout=0)
        if not ready:
            return None
        try:
            return AttemptResult(**ray.get(ref))
        except Exception as exc:  # noqa: BLE001
            return map_exception(exc)


    def read_log(self, handle: str, from_offset: int = 0) -> Optional[LogPart]:
        try:
            lines, nxt, _ = ray.get(self._logs.read.remote(handle, from_offset))
        except Exception:  # noqa: BLE001  sin log en vivo, se sirve el final al terminar
            return None
        return LogPart(lines, nxt)

    def drop_log(self, handle: str) -> None:
        self._logs.drop.remote(handle)
