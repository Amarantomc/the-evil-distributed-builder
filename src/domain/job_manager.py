
from dataclasses import dataclass
import os
import time
from typing import Dict, List, Optional
import uuid

from api.ci_service import LogChunk
from api.job_status import AttemptRecord, TERMINAL_STATES, ArtifactNotFound, FailureKind, JobNotFound, JobSpec, JobState, JobStatus
from domain.dag import validate_job
from domain.i_runtime import AttemptResult, Runtime
from domain.spec_error import UnsupportedJobSpec


@dataclass
class _Record:
    spec: JobSpec
    status: JobStatus
    handle: str
    output: str = ""
    retry_at: Optional[float] = None
    attempt_started_at: float = 0.0


_STATUS_MAP = {
    "OK": (JobState.SUCCEEDED, FailureKind.NONE),
    "TASK_FAILED": (JobState.FAILED_TASK, FailureKind.TASK),
    "TIMEOUT": (JobState.FAILED_TASK, FailureKind.TIMEOUT),
    "INFRA_FAILED": (JobState.FAILED_INFRA, FailureKind.INFRA),
    "WORKER_FAILED": (JobState.FAILED_INFRA, FailureKind.WORKER),
    "NETWORK_FAILED": (JobState.FAILED_INFRA, FailureKind.NETWORK),
}


class JobManager:
    def __init__(self, runtime: Runtime):
        self._rt = runtime
        self._jobs: Dict[str, _Record] = {}
        self._by_request: Dict[str, str] = {}

    def submit(self, spec: JobSpec) -> str:
        # Idempotencia: mismo client_request_id -> mismo job_id
        if spec.client_request_id and spec.client_request_id in self._by_request:
            return self._by_request[spec.client_request_id]
        # Se valida SIEMPRE antes de aceptar el job (ids, deps, ciclos, recursos...)
        tasks = validate_job(spec)
        if len(tasks) > 1:
            raise UnsupportedJobSpec(
                f"jobs with {len(tasks)} tasks are valid but the DAG scheduler is not implemented yet")
        task = tasks[0]
        job_id = uuid.uuid4().hex[:8]
        attempt_id = f"{job_id}-a1"
        handle = self._rt.submit_attempt(attempt_id, task)
        status = JobStatus(job_id=job_id, state=JobState.RUNNING, task_id=task.id,
                           command=task.command, submitted_at=time.time())
        self._jobs[job_id] = _Record(spec, status, handle, attempt_started_at=time.time())
        if spec.client_request_id:
            self._by_request[spec.client_request_id] = job_id
        return job_id

    def _refresh(self, rec: _Record) -> None:
        if rec.status.state in TERMINAL_STATES and rec.retry_at is None:
            return
        now = time.time()
        if rec.retry_at is not None:
            if now < rec.retry_at:
                return
            task = validate_job(rec.spec)[0]
            attempt_no = len(rec.status.attempts) + 1
            rec.handle = self._rt.submit_attempt(f"{rec.status.job_id}-a{attempt_no}", task)
            rec.attempt_started_at = now
            rec.retry_at = None
            rec.status.state = JobState.RUNNING
            rec.status.retrying = False
            return
        res: Optional[AttemptResult] = self._rt.poll(rec.handle)
        if res is None:
            return
        state, kind = _STATUS_MAP.get(res.status, (JobState.FAILED_INFRA, FailureKind.INFRA))
        rec.status.attempts.append(AttemptRecord(
            attempt=len(rec.status.attempts) + 1, node=res.node, cause=kind,
            duration_s=res.duration_s if res.duration_s > 0 else now - rec.attempt_started_at,
            detail=res.detail, exit_code=res.exit_code,
            node_id=res.node_id, node_ip=res.node_ip))
        rec.status.state = state
        rec.status.failure_kind = kind
        rec.status.exit_code = res.exit_code
        rec.status.node = res.node
        rec.status.detail = res.detail
        rec.status.finished_at = now
        rec.output = res.output
        rec.status.artifacts = dict(res.artifacts)
        task = validate_job(rec.spec)[0]
        retries_used = len(rec.status.attempts) - 1
        if kind in task.retry.on and retries_used < task.retry.max:
            rec.status.finished_at = None
            rec.retry_at = now + task.retry.backoff_s
            rec.status.retrying = True

    def _get(self, job_id: str) -> _Record:
        rec = self._jobs.get(job_id)
        if rec is None:
            raise JobNotFound(job_id)
        self._refresh(rec)
        return rec

    def get(self, job_id: str) -> JobStatus:
        return self._get(job_id).status

    def logs(self, job_id: str, from_offset: int = 0) -> LogChunk:
        rec = self._get(job_id)
        lines = rec.output.splitlines()
        finished = rec.status.state in TERMINAL_STATES and rec.retry_at is None
        return LogChunk(lines=lines[from_offset:], next_offset=len(lines), finished=finished)

    def list(self) -> List[JobStatus]:
        return [self.get(j) for j in self._jobs]
    
    def artifact_ref(self, job_id: str, task_id: str, path: str) -> dict:
        """Devuelve {sha256, size} del artefacto publicado por una tarea.

        Hasta que exista el planificador del DAG, un job ejecuta una sola tarea.
        """
        st = self.get(job_id)
        if task_id != st.task_id:
            raise ArtifactNotFound(f"task not found: {task_id}")
        ref = st.artifacts.get(os.path.normpath(path))
        if ref is None:
            raise ArtifactNotFound(f"{job_id}/{task_id}/{path}")
        return ref
