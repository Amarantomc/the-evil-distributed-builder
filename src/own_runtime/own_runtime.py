"""Runtime con cola central y protocolo de leases para workers pull.

"""


import hashlib
import os
import socket
import threading
import time
from dataclasses import asdict, dataclass
from typing import Dict, List, Optional

from api.job_status import Resources, TaskSpec
from domain.i_blob_store import BlobNotFound
from domain.i_runtime import AttemptResult, LogPart, Runtime
from worker_exec.sandbox import run_command


@dataclass
class _Attempt:
    task: TaskSpec
    result_key: str
    attempt_no: int
    state: str = "QUEUED"
    worker_id: Optional[str] = None
    token: Optional[str] = None
    expires_at: float = 0.0
    result: Optional[AttemptResult] = None
    log: str = ""


class OwnRuntime(Runtime):
    """Coordinador en memoria; workers solicitan tareas y renuevan sus leases."""

    def __init__(self, lease_ttl_s: float = 30.0, embedded_workers: int = 0,
                 work_root: Optional[str] = None):
         
        self.lease_ttl_s = float(lease_ttl_s)
        self.work_root = work_root
        self._cv = threading.Condition(threading.RLock())
        self._attempts: Dict[str, _Attempt] = {}
        self._blobs: Dict[str, bytes] = {}
        self._completed_keys: Dict[str, tuple] = {}
        self._workers: List[threading.Thread] = []
        self._closed = False
        for i in range(max(0, int(embedded_workers))):
            thread = threading.Thread(target=self._worker_loop,
                                      args=(f"local-{i + 1}", _host_capacity()), daemon=True)
            thread.start()
            self._workers.append(thread)

    def put_blob(self, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        with self._cv:
            self._blobs.setdefault(digest, bytes(data))
        return digest

    def get_blob(self, digest: str) -> bytes:
        with self._cv:
            data = self._blobs.get(digest)
        if data is None:
            raise BlobNotFound(digest)
        if hashlib.sha256(data).hexdigest() != digest:
            raise RuntimeError(f"corrupt blob: {digest}")
        return data

    def blobs_available(self, hashes: List[str]) -> bool:
        with self._cv:
            return all(h in self._blobs for h in hashes)

    def submit_attempt(self, attempt_id: str, task: TaskSpec,
                       result_key: Optional[str] = None, attempt_no: int = 1) -> str:
        key = result_key or attempt_id
        with self._cv:
            if attempt_id in self._attempts:
                return attempt_id
            previous = self._completed_keys.get(key)
            if previous and previous[0] == attempt_no:
                result = previous[1]
                self._attempts[attempt_id] = _Attempt(task, key, attempt_no,
                    state="DONE", result=AttemptResult(**{**asdict(result), "replayed": True,
                                                          "replayed_from": previous[2]}))
            elif previous and previous[0] > attempt_no:
                self._attempts[attempt_id] = _Attempt(task, key, attempt_no, state="DONE",
                    result=AttemptResult(status="STALE_ATTEMPT", detail="attempt epoch superseded"))
            else:
                self._attempts[attempt_id] = _Attempt(task, key, attempt_no)
                self._cv.notify_all()
        return attempt_id

    def _expire_locked(self, now: float) -> None:
        for item in self._attempts.values():
            if item.state == "LEASED" and now >= item.expires_at:
                item.state, item.worker_id, item.token = "QUEUED", None, None

    def lease_task(self, capacity: Resources, worker_id: str = "worker") -> Optional[dict]:
        """Obtiene una tarea compatible; capacidad es la capacidad libre anunciada."""
        cpus = float(capacity.cpus)
        memory = int(capacity.memory_mb)
         
        now = time.monotonic()
        with self._cv:
            self._expire_locked(now)
            for attempt_id, item in self._attempts.items():
                if item.state != "QUEUED":
                    continue
                req = item.task.resources
                # memory_mb=0 expresa capacidad no anunciada (o requisito sin reserva).
                if req.cpus > cpus or (req.memory_mb and memory and req.memory_mb > memory):
                    continue
                token = hashlib.sha256(f"{attempt_id}:{time.time_ns()}:{worker_id}".encode()).hexdigest()
                item.state, item.worker_id, item.token = "LEASED", worker_id, token
                item.expires_at = now + self.lease_ttl_s
                return {"attempt_id": attempt_id, "token": token,
                        "lease_expires_in_s": self.lease_ttl_s,
                        "task": asdict(item.task), "attempt_no": item.attempt_no}
        return None

    def renew_lease(self, attempt_id: str, token: str) -> bool:
        with self._cv:
            self._expire_locked(time.monotonic())
            item = self._attempts.get(attempt_id)
            if not item or item.state != "LEASED" or item.token != token:
                return False
            item.expires_at = time.monotonic() + self.lease_ttl_s
            return True

    def complete(self, attempt_id: str, result: AttemptResult | dict,
                 token: Optional[str] = None) -> bool:
        """Acepta una sola finalización del lease vigente; tokens antiguos quedan cercados."""
        if isinstance(result, dict):
            result = AttemptResult(**result)
        with self._cv:
            self._expire_locked(time.monotonic())
            item = self._attempts.get(attempt_id)
            if not item or item.state != "LEASED" or (token is not None and item.token != token):
                return False
            if token is None:
                return False
            item.result, item.state = result, "DONE"
            self._completed_keys[item.result_key] = (item.attempt_no, result, attempt_id)
            self._cv.notify_all()
            return True

    def execute_lease(self, lease: dict) -> bool:
        """Ejecutor de referencia para un worker local; los workers remotos usan sandbox igual."""
        task = TaskSpec.from_dict(lease["task"])
        try:
            inputs = [self.get_blob(a.sha256) for a in task.inputs]
        except BlobNotFound as exc:
            return self.complete(lease["attempt_id"], AttemptResult(
                status="TASK_FAILED", detail=f"input artifact not found: {exc.args[0]}"), lease["token"])
        log_parts: List[str] = []
        def append(text: str) -> None:
            log_parts.append(text)
            with self._cv:
                attempt = self._attempts.get(lease["attempt_id"])
                if attempt and attempt.token == lease["token"]:
                    attempt.log += text
        start = time.monotonic()
        result = run_command(task.command, task.timeout_s, lease["attempt_id"],
                             work_root=self.work_root, inputs=inputs, outputs=task.outputs,
                             env=task.env, on_output=append)
        artifacts = {path: {"sha256": self.put_blob(data), "size": len(data)}
                     for path, data in result.artifacts.items()}
        status = "TIMEOUT" if result.timed_out else (
            "TASK_FAILED" if result.exit_code != 0 or result.error else "OK")
        return self.complete(lease["attempt_id"], AttemptResult(
            status=status, exit_code=result.exit_code, output=result.output,
            node=os.environ.get("NODE_NAME", socket.gethostname()),
            duration_s=result.duration_s or time.monotonic() - start,
            detail=result.error or "", artifacts=artifacts,
            log_sha256=self.put_blob(result.output.encode()) if result.output else None,
            log_truncated=result.truncated), lease["token"])

    def poll(self, handle: str) -> Optional[AttemptResult]:
        with self._cv:
            self._expire_locked(time.monotonic())
            item = self._attempts.get(handle)
            if item and item.state == "DONE":
                return item.result
            return None

    def read_log(self, handle: str, from_offset: int = 0) -> Optional[LogPart]:
        with self._cv:
            item = self._attempts.get(handle)
            if not item:
                return None
            lines = item.log.splitlines()
            return LogPart(lines[from_offset:], max(len(lines), from_offset))

    def drop_log(self, handle: str) -> None:
        with self._cv:
            if handle in self._attempts:
                self._attempts[handle].log = ""

    def _worker_loop(self, worker_id: str, capacity: Resources) -> None:
        while not self._closed:
            lease = self.lease_task(capacity, worker_id)
            if lease is None:
                with self._cv:
                    self._cv.wait(timeout=0.25)
                continue
            self.execute_lease(lease)


def _host_capacity() -> Resources:
    try:
        cpus = float(os.cpu_count() or 1)
    except (TypeError, ValueError):
        cpus = 1.0
    # 0 significa sin reserva de memoria, igual que en TaskSpec.
    return Resources(cpus=cpus, memory_mb=0)
