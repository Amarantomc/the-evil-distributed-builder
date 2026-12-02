import os
from typing import Dict, List, Optional

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from api.job_status import TaskSpec
from domain.i_runtime import AttemptResult, LogPart, Runtime
from ray_runtime.artifact_store import RayBlobStore, get_or_create_store
from ray_runtime.error_mapping import map_exception
from ray_runtime.executor import run_attempt
from ray_runtime.log_store import LogStoreActor


class RayRuntime(Runtime):
    def __init__(self):
        self._refs: Dict[str, Optional["ray.ObjectRef"]] = {}
        self._node_metadata: Dict[str, dict] = {}
        self._completed: Dict[str, AttemptResult] = {}
        self._logs = LogStoreActor.remote()
        self._blobs = RayBlobStore(get_or_create_store())

    def submit_attempt(self, attempt_id: str, task: TaskSpec,
                       result_key: Optional[str] = None, attempt_no: int = 1) -> str:
        # Check the result ledger before scheduling any new command execution.
        result_key = result_key or attempt_id
        store = RayBlobStore()
        prepared = store.prepare_attempt(result_key, attempt_id, attempt_no)
        if "committed" in prepared:
            self._set_completed(attempt_id, _replayed_result(prepared["committed"]))
            return attempt_id
        if prepared.get("stale"):
            self._set_completed(attempt_id, AttemptResult(
                status="STALE_ATTEMPT", detail="attempt epoch has been superseded"))
            return attempt_id

        opts = {"num_cpus": task.resources.cpus, "max_retries": 0}
        if task.pin:
            try:
                pinned_node_id = _resolve_node_id(task.pin)
            except ValueError as exc:
                self._set_completed(attempt_id, AttemptResult(
                    status="INFRA_FAILED", detail=str(exc)))
                return attempt_id
            opts["scheduling_strategy"] = NodeAffinitySchedulingStrategy(
                node_id=pinned_node_id, soft=False)
        if task.resources.memory_mb:
            opts["memory"] = task.resources.memory_mb * 1024 * 1024
        hashes = [artifact.sha256 for artifact in task.inputs]
        try:
            self._node_metadata[attempt_id] = {
                str(node.get("NodeID")): node for node in ray.nodes()
                if node.get("NodeID")
            }
        except Exception:  # noqa: BLE001 - metadata lookup must not block submission
            self._node_metadata[attempt_id] = {}
        ref = run_attempt.options(**opts).remote(
            task.command, task.timeout_s, attempt_id, hashes, list(task.outputs),
            dict(task.env), result_key, attempt_no,
            os.environ.get("CI_FAULT_DROP_ACK") == "1", self._logs)
        self._refs[attempt_id] = ref
        return attempt_id

    def _set_completed(self, attempt_id: str, result: AttemptResult) -> None:
        self._refs[attempt_id] = None
        self._node_metadata[attempt_id] = {}
        self._completed[attempt_id] = result

    def poll(self, handle: str) -> Optional[AttemptResult]:
        if handle in self._completed:
            return self._completed[handle]
        ref = self._refs[handle]
        ready, _ = ray.wait([ref], timeout=0)
        if not ready:
            return None
        try:
            return AttemptResult(**ray.get(ref))
        except Exception as exc:  # noqa: BLE001
            return map_exception(exc, self._node_metadata.get(handle))

    def read_log(self, handle: str, from_offset: int = 0) -> Optional[LogPart]:
        try:
            lines, nxt, _ = ray.get(self._logs.read.remote(handle, from_offset))
        except Exception:  # noqa: BLE001  sin log en vivo, se sirve el final al terminar
            return None
        return LogPart(lines, nxt)

    def drop_log(self, handle: str) -> None:
        self._logs.drop.remote(handle)

    def blobs_available(self, hashes: List[str]) -> bool:
        return all(self._blobs.has(h) for h in hashes)


def _replayed_result(committed: dict) -> AttemptResult:
    result = dict(committed["result"])
    result["replayed"] = True
    result["replayed_from"] = committed["attempt_id"]
    return AttemptResult(**result)


def _resolve_node_id(pin: str) -> str:
    """Resolve an operator-facing hostname/address to a live Ray node ID."""
    nodes = [node for node in ray.nodes() if node.get("Alive")]
    matches = []
    for node in nodes:
        aliases = {
            node.get("NodeManagerHostname"), node.get("NodeManagerAddress"),
            node.get("NodeID"),
        }
        if pin in aliases:
            matches.append(node)
    if len(matches) == 1:
        return matches[0]["NodeID"]
    available = sorted({
        alias for node in nodes
        for alias in (node.get("NodeManagerHostname"), node.get("NodeManagerAddress"))
        if alias
    })
    if not matches:
        raise ValueError(f"cannot pin task: Ray node '{pin}' is not alive; available nodes: {available}")
    raise ValueError(f"cannot pin task: Ray node name '{pin}' is ambiguous")
