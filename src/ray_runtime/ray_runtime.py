
import os
from typing import Dict, Optional
from api.job_status import TaskSpec
from domain.i_runtime import AttemptResult, Runtime
import ray
from ray_runtime.executor import run_attempt
from ray_runtime.error_mapping import map_exception

class RayRuntime (Runtime):
    def __init__(self):
        self._refs: Dict[str, "ray.ObjectRef"] = {}
        self._max_retries = int(os.environ.get("CI_RAY_MAX_RETRIES", "0"))

    def submit_attempt(self, attempt_id: str, task: TaskSpec) -> str:
        opts = {"num_cpus": task.resources.cpus, "max_retries": self._max_retries}
        if task.resources.memory_mb:
            opts["memory"] = task.resources.memory_mb * 1024 * 1024   # Ray usa bytes
        hashes = [a.sha256 for a in task.inputs]
        ref = run_attempt.options(**opts).remote(
            task.command, task.timeout_s, attempt_id, hashes, list(task.outputs),
            dict(task.env))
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
