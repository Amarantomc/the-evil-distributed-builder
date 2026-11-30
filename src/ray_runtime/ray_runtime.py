
from typing import Dict, Optional
from api.job_status import TaskSpec
from domain.i_runtime import AttemptResult, Runtime
import ray
from ray_runtime.executor import run_attempt
from ray_runtime.error_mapping import map_exception

class RayRuntime (Runtime):
    def __init__(self):
        self._refs: Dict[str, "ray.ObjectRef"] = {}
        self._node_metadata: Dict[str, dict] = {}

    def submit_attempt(self, attempt_id: str, task: TaskSpec) -> str:
        # JobManager owns retries so every physical execution is recorded once.
        opts = {"num_cpus": task.resources.cpus, "max_retries": 0}
        if task.resources.memory_mb:
            opts["memory"] = task.resources.memory_mb * 1024 * 1024   # Ray usa bytes
        hashes = [a.sha256 for a in task.inputs]
        try:
            self._node_metadata[attempt_id] = {
                str(node.get("NodeID")): node for node in ray.nodes()
                if node.get("NodeID")
            }
        except Exception:  # noqa: BLE001 - scheduling must continue if metadata is unavailable
            self._node_metadata[attempt_id] = {}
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
            return map_exception(exc, self._node_metadata.get(handle))
