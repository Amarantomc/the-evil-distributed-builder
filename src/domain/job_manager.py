from dataclasses import dataclass, field, replace
import os
import time
from typing import Dict, List, Optional
import uuid

from api.ci_service import LogChunk
from api.job_status import (
    AttemptRecord, ArtifactNotFound, ArtifactRef, FailureKind, JobNotFound,
    JobSpec, JobState, JobStatus, TASK_TERMINAL_STATES, TERMINAL_STATES,
    TaskSpec, TaskState, TaskStatus,
)
from domain.dag import validate_job
from domain.i_runtime import AttemptResult, Runtime


@dataclass
class _TaskRec:
    spec: TaskSpec
    status: TaskStatus
    handle: Optional[str] = None
    output: str = ""
    retry_at: Optional[float] = None
    attempt_started_at: float = 0.0
    committed_attempt_no: int = 0


@dataclass
class _Record:
    spec: JobSpec
    status: JobStatus
    tasks: Dict[str, _TaskRec]
    finish_order: List[str] = field(default_factory=list)
    attempt_history: List[AttemptRecord] = field(default_factory=list)


_STATUS_MAP = {
    "OK": (TaskState.SUCCEEDED, FailureKind.NONE),
    "TASK_FAILED": (TaskState.FAILED_TASK, FailureKind.TASK),
    "TIMEOUT": (TaskState.FAILED_TASK, FailureKind.TIMEOUT),
    "INFRA_FAILED": (TaskState.FAILED_INFRA, FailureKind.INFRA),
    "WORKER_FAILED": (TaskState.FAILED_INFRA, FailureKind.WORKER),
    "NETWORK_FAILED": (TaskState.FAILED_INFRA, FailureKind.NETWORK),
}
_FAILED = {TaskState.FAILED_TASK, TaskState.FAILED_INFRA, TaskState.SKIPPED}


class JobManager:
    """Avanza el DAG al consultar estado/logs; las tareas listas corren en paralelo."""

    def __init__(self, runtime: Runtime):
        self._rt = runtime
        self._jobs: Dict[str, _Record] = {}
        self._by_request: Dict[str, str] = {}

    def submit(self, spec: JobSpec) -> str:
        if spec.client_request_id and spec.client_request_id in self._by_request:
            return self._by_request[spec.client_request_id]
        ordered = validate_job(spec)
        job_id = uuid.uuid4().hex[:8]
        tasks = {
            task.id: _TaskRec(task, TaskStatus(id=task.id, command=task.command,
                                               deps=list(task.deps)))
            for task in ordered
        }
        single = len(ordered) == 1
        status = JobStatus(
            job_id=job_id, state=JobState.RUNNING,
            command=ordered[0].command if single else f"{len(ordered)} tasks",
            name=spec.name, task_id=ordered[0].id if single else "",
            submitted_at=time.time(), tasks=[t.status for t in tasks.values()],
        )
        rec = _Record(spec, status, tasks)
        self._jobs[job_id] = rec
        if spec.client_request_id:
            self._by_request[spec.client_request_id] = job_id
        self._advance(rec)
        return job_id

    def _advance(self, rec: _Record) -> None:
        if rec.status.state in TERMINAL_STATES and not rec.status.retrying:
            return
        progressed = True
        while progressed:
            progressed = False
            now = time.time()
            for task in rec.tasks.values():
                status = task.status
                if status.state is TaskState.RUNNING:
                    if task.retry_at is not None:
                        if now >= task.retry_at:
                            task.retry_at = None
                            self._launch(rec, task)
                            progressed = True
                        continue
                    result = self._rt.poll(task.handle)
                    if result is not None:
                        progressed = self._commit_result(
                            rec, task, task.status.attempts, result, now) or progressed
                elif status.state is TaskState.PENDING:
                    deps = [rec.tasks[dep].status.state for dep in task.spec.deps]
                    if any(state in _FAILED for state in deps):
                        status.state = TaskState.SKIPPED
                        status.detail = "skipped: a dependency did not succeed"
                        status.finished_at = now
                        rec.finish_order.append(status.id)
                        progressed = True
                    elif all(state is TaskState.SUCCEEDED for state in deps):
                        self._launch(rec, task)
                        progressed = True
        self._summarize(rec)

    def _launch(self, rec: _Record, task: _TaskRec) -> None:
        extra: List[ArtifactRef] = []
        for use in task.spec.uses:
            source, _, path = use.partition(":")
            artifact = rec.tasks[source].status.artifacts.get(os.path.normpath(path))
            if artifact is None:
                self._fail(rec, task, f"artifact '{use}' was not published by '{source}'")
                return
            extra.append(ArtifactRef(path=os.path.normpath(path), sha256=artifact["sha256"],
                                     size=artifact["size"]))
        attempt_no = task.status.attempts + 1
        attempt_id = f"{rec.status.job_id}-{task.spec.id}-a{attempt_no}"
        task.handle = self._rt.submit_attempt(
            attempt_id, replace(task.spec, inputs=[*task.spec.inputs, *extra]),
            f"{rec.status.job_id}:{task.spec.id}", attempt_no)
        task.status.state = TaskState.RUNNING
        task.status.attempts = attempt_no
        task.status.started_at = time.time()
        task.attempt_started_at = task.status.started_at
        task.status.finished_at = None
        rec.status.retrying = any(t.retry_at is not None for t in rec.tasks.values())

    def _fail(self, rec: _Record, task: _TaskRec, detail: str) -> None:
        status = task.status
        status.state = TaskState.FAILED_TASK
        status.failure_kind = FailureKind.TASK
        status.detail = detail
        status.finished_at = time.time()
        rec.finish_order.append(status.id)

    def _commit_result(self, rec: _Record, task: _TaskRec, attempt_no: int,
                        result: AttemptResult, now: float) -> bool:
        status = task.status
        # A duplicate delivery or a response from an older epoch cannot mutate state.
        if attempt_no != status.attempts or attempt_no <= task.committed_attempt_no:
            return False
        task.committed_attempt_no = attempt_no
        status.state, status.failure_kind = _STATUS_MAP.get(
            result.status, (TaskState.FAILED_INFRA, FailureKind.INFRA))
        status.exit_code = result.exit_code
        status.node = result.node
        status.detail = result.detail
        status.finished_at = now
        status.duration_s = result.duration_s or None
        status.artifacts = dict(result.artifacts)
        task.output = result.output

        attempt = AttemptRecord(
            attempt=status.attempts,
            attempt_id=f"{rec.status.job_id}-{task.spec.id}-a{attempt_no}",
            node=result.node, cause=status.failure_kind,
            duration_s=(result.duration_s if result.duration_s > 0
                        else max(0.0, now - task.attempt_started_at)),
            detail=result.detail, exit_code=result.exit_code,
            node_id=result.node_id, node_ip=result.node_ip, task_id=task.spec.id,
            replayed=result.replayed, replayed_from=result.replayed_from,
        )
        status.attempt_history.append(attempt)
        rec.attempt_history.append(attempt)

        retries_used = status.attempts - 1
        if status.failure_kind in task.spec.retry.on and retries_used < task.spec.retry.max:
            task.retry_at = now + task.spec.retry.backoff_s
            # Keep the DAG node active so dependants wait through the backoff.
            status.state = TaskState.RUNNING
            rec.status.retrying = True
        else:
            task.retry_at = None
            rec.finish_order.append(status.id)
        return True

    def _summarize(self, rec: _Record) -> None:
        job = rec.status
        task_statuses = [task.status for task in rec.tasks.values()]
        job.tasks = task_statuses
        job.attempts = list(rec.attempt_history)
        if len(task_statuses) == 1:
            only = task_statuses[0]
            job.failure_kind = only.failure_kind
            job.exit_code = only.exit_code
            job.node = only.node
            job.detail = only.detail
            job.artifacts = dict(only.artifacts)
        else:
            job.artifacts = {
                f"{task.id}:{path}": artifact
                for task in task_statuses for path, artifact in task.artifacts.items()
            }

        retrying = any(task.retry_at is not None for task in rec.tasks.values())
        job.retrying = retrying
        if retrying:
            job.state = JobState.FAILED_INFRA
            if rec.attempt_history:
                job.failure_kind = rec.attempt_history[-1].cause
            job.finished_at = None
            return
        if not all(status.state in TASK_TERMINAL_STATES for status in task_statuses):
            job.state = JobState.RUNNING
            job.finished_at = None
            return
        if any(status.state is TaskState.FAILED_INFRA for status in task_statuses):
            job.state = JobState.FAILED_INFRA
        elif any(status.state in _FAILED for status in task_statuses):
            job.state = JobState.FAILED_TASK
        else:
            job.state = JobState.SUCCEEDED
        job.finished_at = max((status.finished_at or 0.0 for status in task_statuses), default=time.time())

    def _get(self, job_id: str) -> _Record:
        rec = self._jobs.get(job_id)
        if rec is None:
            raise JobNotFound(job_id)
        self._advance(rec)
        return rec

    def get(self, job_id: str) -> JobStatus:
        return self._get(job_id).status

    def logs(self, job_id: str, from_offset: int = 0, task_id: Optional[str] = None) -> LogChunk:
        rec = self._get(job_id)
        if task_id is None and len(rec.tasks) == 1:
            task_id = next(iter(rec.tasks))
        if task_id is not None:
            task = rec.tasks.get(task_id)
            if task is None:
                raise JobNotFound(f"{job_id}/{task_id}")
            lines = task.output.splitlines()
            finished = task.status.state in TASK_TERMINAL_STATES
        else:
            lines = [f"[{task_id}] {line}" for task_id in rec.finish_order
                     for line in rec.tasks[task_id].output.splitlines()]
            finished = rec.status.state in TERMINAL_STATES and not rec.status.retrying
        return LogChunk(lines=lines[from_offset:], next_offset=len(lines), finished=finished)

    def list(self) -> List[JobStatus]:
        return [self.get(job_id) for job_id in self._jobs]

    def artifact_ref(self, job_id: str, task_id: str, path: str) -> dict:
        rec = self._get(job_id)
        task = rec.tasks.get(task_id)
        if task is None:
            raise ArtifactNotFound(f"task not found: {task_id}")
        artifact = task.status.artifacts.get(os.path.normpath(path))
        if artifact is None:
            raise ArtifactNotFound(f"{job_id}/{task_id}/{path}")
        return artifact
