
from dataclasses import dataclass, field, replace
import os
import time
from typing import Dict, List, Optional
import uuid

from api.ci_service import LogChunk
from api.job_status import (TASK_TERMINAL_STATES, TERMINAL_STATES, ArtifactNotFound, ArtifactRef,
                            FailureKind, JobNotFound, JobSpec, JobState, JobStatus, TaskSpec,
                            TaskState, TaskStatus)
from domain.dag import validate_job
from domain.i_runtime import AttemptResult, Runtime
from domain.log_store import split_lines


@dataclass
class _TaskRec:
    spec: TaskSpec
    status: TaskStatus
    handle: Optional[str] = None
    output: str = ""


@dataclass
class _Record:
    spec: JobSpec
    status: JobStatus
    tasks: Dict[str, _TaskRec]                                  # en orden topologico
    finish_order: List[str] = field(default_factory=list)       # ids, por orden de fin


_STATUS_MAP = {
    "OK": (TaskState.SUCCEEDED, FailureKind.NONE),
    "TASK_FAILED": (TaskState.FAILED_TASK, FailureKind.TASK),
    "TIMEOUT": (TaskState.FAILED_TASK, FailureKind.TIMEOUT),
    "INFRA_FAILED": (TaskState.FAILED_INFRA, FailureKind.INFRA),
}
_FAILED = {TaskState.FAILED_TASK, TaskState.FAILED_INFRA, TaskState.SKIPPED}


class JobManager:
    """Planifica el DAG de un job. No hay hilo propio: el avance se calcula cuando
    alguien consulta (submit/get/logs/list), igual que el polling del cliente."""

    def __init__(self, runtime: Runtime):
        self._rt = runtime
        self._jobs: Dict[str, _Record] = {}
        self._by_request: Dict[str, str] = {}

    def submit(self, spec: JobSpec) -> str:
        # Idempotencia: mismo client_request_id -> mismo job_id
        if spec.client_request_id and spec.client_request_id in self._by_request:
            return self._by_request[spec.client_request_id]
        # Se valida SIEMPRE antes de aceptar el job (ids, deps, ciclos, recursos...)
        ordered = validate_job(spec)
        job_id = uuid.uuid4().hex[:8]
        tasks = {t.id: _TaskRec(t, TaskStatus(id=t.id, command=t.command, deps=list(t.deps)))
                 for t in ordered}
        single = len(ordered) == 1
        status = JobStatus(job_id=job_id, state=JobState.RUNNING,
                           command=ordered[0].command if single else f"{len(ordered)} tasks",
                           name=spec.name, task_id=ordered[0].id if single else "",
                           submitted_at=time.time(), tasks=[t.status for t in tasks.values()])
        rec = _Record(spec, status, tasks)
        self._jobs[job_id] = rec
        if spec.client_request_id:
            self._by_request[spec.client_request_id] = job_id
        self._advance(rec)
        return job_id
    

    def _advance(self, rec: _Record) -> None:
        """Lleva el DAG al punto fijo: recoge resultados, salta lo que depende de un
        fallo y lanza lo que ya tiene todas sus dependencias OK."""
        if rec.status.state in TERMINAL_STATES:
            return
        progressed = True
        while progressed:
            progressed = False
            for t in rec.tasks.values():
                st = t.status
                if st.state is TaskState.RUNNING:
                    res: Optional[AttemptResult] = self._rt.poll(t.handle)
                    if res is not None:
                        self._finish(rec, t, res)
                        progressed = True
                elif st.state is TaskState.PENDING:
                    dep_states = [rec.tasks[d].status.state for d in t.spec.deps]
                    if any(s in _FAILED for s in dep_states):
                        st.state = TaskState.SKIPPED
                        st.detail = "skipped: a dependency did not succeed"
                        st.finished_at = time.time()
                        rec.finish_order.append(st.id)
                        progressed = True
                    elif all(s is TaskState.SUCCEEDED for s in dep_states):
                        self._launch(rec, t)
                        progressed = True
        self._summarize(rec)

    def _launch(self, rec: _Record, t: _TaskRec) -> None:
        # Las entradas `uses` ("dep:ruta") se resuelven ahora a blobs ya publicados.
        extra: List[ArtifactRef] = []
        for u in t.spec.uses:
            src, _, path = u.partition(":")
            ref = rec.tasks[src].status.artifacts.get(os.path.normpath(path))
            if ref is None:
                self._fail(rec, t, f"artifact '{u}' was not published by '{src}'")
                return
            extra.append(ArtifactRef(path=os.path.normpath(path), sha256=ref["sha256"],
                                     size=ref["size"]))
        attempt = t.status.attempts + 1
        attempt_id = f"{rec.status.job_id}-{t.spec.id}-a{attempt}"
        t.handle = self._rt.submit_attempt(
            attempt_id, replace(t.spec, inputs=[*t.spec.inputs, *extra]))
        t.status.state = TaskState.RUNNING
        t.status.attempts = attempt
        t.status.started_at = time.time()

    def _fail(self, rec: _Record, t: _TaskRec, detail: str) -> None:
        t.status.state = TaskState.FAILED_TASK
        t.status.failure_kind = FailureKind.TASK
        t.status.detail = detail
        t.status.finished_at = time.time()
        rec.finish_order.append(t.status.id)

    def _finish(self, rec: _Record, t: _TaskRec, res: AttemptResult) -> None:
        st = t.status
        st.state, st.failure_kind = _STATUS_MAP.get(
            res.status, (TaskState.FAILED_INFRA, FailureKind.INFRA))
        st.exit_code = res.exit_code
        st.node = res.node
        st.detail = res.detail
        st.finished_at = time.time()      # momento en que lo NOTAMOS, no en que acabo
        st.duration_s = res.duration_s or None
        st.artifacts = dict(res.artifacts)
        st.log_sha256, st.log_truncated = res.log_sha256, res.log_truncated
        t.output = res.output
        self._rt.drop_log(t.handle)       # el log final ya esta aqui; liberar el en vivo
        rec.finish_order.append(st.id)

    def _summarize(self, rec: _Record) -> None:
        job, tasks = rec.status, [t.status for t in rec.tasks.values()]
        if len(tasks) == 1:     # job v1: los campos planos reflejan su unica tarea
            t = tasks[0]
            job.failure_kind, job.exit_code, job.node = t.failure_kind, t.exit_code, t.node
            job.attempts, job.detail, job.artifacts = max(t.attempts, 1), t.detail, dict(t.artifacts)
        else:
            job.artifacts = {f"{t.id}:{p}": ref for t in tasks for p, ref in t.artifacts.items()}
        if not all(t.state in TASK_TERMINAL_STATES for t in tasks):
            return
        if any(t.state is TaskState.FAILED_INFRA for t in tasks):
            job.state = JobState.FAILED_INFRA
        elif any(t.state in _FAILED for t in tasks):
            job.state = JobState.FAILED_TASK
        else:
            job.state = JobState.SUCCEEDED
        job.finished_at = max(t.finished_at or 0.0 for t in tasks)


    def _get(self, job_id: str) -> _Record:
        rec = self._jobs.get(job_id)
        if rec is None:
            raise JobNotFound(job_id)
        self._advance(rec)
        return rec

    def get(self, job_id: str) -> JobStatus:
        return self._get(job_id).status

    def logs(self, job_id: str, from_offset: int = 0, task_id: Optional[str] = None) -> LogChunk:
        """Logs de una tarea; sin `task_id`, los de todo el job.

        En un DAG, la vista del job concatena las tareas YA terminadas en orden de fin
        con prefijo `[id]`: solo se anade al final, asi los offsets siguen siendo validos.
        Mientras una tarea corre, sus lineas salen del log en vivo del runtime; al acabar, del
        log final (ambos se parten igual, el offset sigue valiendo). Solo se sirve el ULTIMO
        intento, asi los reintentos no mezclan sus lineas.
        """
        rec = self._get(job_id)
        if task_id is None and len(rec.tasks) == 1:
            task_id = next(iter(rec.tasks))
        if task_id is not None:
            t = rec.tasks.get(task_id)
            if t is None:
                raise JobNotFound(f"{job_id}/{task_id}")
            attempt = t.status.attempts
            if t.status.state is TaskState.RUNNING:
                part = self._rt.read_log(t.handle, from_offset)
                if part is not None:
                    return LogChunk(lines=part.lines, next_offset=part.next_offset,
                                    finished=False, attempt=attempt)
            lines = split_lines(t.output)
            finished = t.status.state in TASK_TERMINAL_STATES
        else:
            attempt = 0
            lines = [f"[{i}] {ln}" for i in rec.finish_order
                     for ln in split_lines(rec.tasks[i].output)]
            finished = rec.status.state in TERMINAL_STATES
        return LogChunk(lines=lines[from_offset:], next_offset=max(len(lines), from_offset),
                        finished=finished, attempt=attempt)

    def list(self) -> List[JobStatus]:
        return [self.get(j) for j in self._jobs]

    def artifact_ref(self, job_id: str, task_id: str, path: str) -> dict:
        """Devuelve {sha256, size} del artefacto publicado por una tarea."""
        rec = self._get(job_id)
        t = rec.tasks.get(task_id)
        if t is None:
            raise ArtifactNotFound(f"task not found: {task_id}")
        ref = t.status.artifacts.get(os.path.normpath(path))
        if ref is None:
            raise ArtifactNotFound(f"{job_id}/{task_id}/{path}")
        return ref
