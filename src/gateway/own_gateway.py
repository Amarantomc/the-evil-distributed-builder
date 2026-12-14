"""Servicio CI local sobre OwnRuntime (sin dependencias de Ray)."""
import os
from typing import List, Optional

from api.ci_service import CiService, LogChunk
from api.job_status import ArtifactNotFound, JobSpec, JobStatus
from domain.job_manager import JobManager
from own_runtime import OwnRuntime


class OwnGateway(CiService):
    def __init__(self, runtime: Optional[OwnRuntime] = None):
        workers = max(1, int(os.environ.get("CI_OWN_WORKERS", "1")))
        self.runtime = runtime or OwnRuntime(embedded_workers=workers)
        self._manager = JobManager(self.runtime)

    def submit_job(self, spec: JobSpec) -> str:
        return self._manager.submit(spec)

    def get_job(self, job_id: str) -> JobStatus:
        return self._manager.get(job_id)

    def stream_logs(self, job_id: str, from_offset: int = 0,
                    task_id: Optional[str] = None) -> LogChunk:
        return self._manager.logs(job_id, from_offset, task_id)

    def list_jobs(self) -> List[JobStatus]:
        return self._manager.list()

    def put_blob(self, data: bytes) -> str:
        return self.runtime.put_blob(data)

    def get_artifact(self, job_id: str, task_id: str, path: str) -> bytes:
        ref = self._manager.artifact_ref(job_id, task_id, path)
        try:
            return self.runtime.get_blob(ref["sha256"])
        except KeyError:
            raise ArtifactNotFound(f"{job_id}/{task_id}/{path}") from None
