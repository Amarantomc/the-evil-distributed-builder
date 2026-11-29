from collections import Counter
from dataclasses import asdict
from typing import List

import ray

from api.ci_service import CiService, LogChunk
from api.job_status import ArtifactNotFound, AttemptRecord, FailureKind, JobNotFound, JobSpec, JobState, JobStatus
from domain.i_blob_store import BlobNotFound
from domain.spec_error import InvalidJobSpec, UnsupportedJobSpec
from ray_runtime import cluster
from ray_runtime.artifact_store import RayBlobStore, get_or_create_store
from ray_runtime.executor import whoami



def _to_status(d: dict) -> JobStatus:
    d = dict(d)
    d["state"] = JobState(d["state"])
    d["failure_kind"] = FailureKind(d["failure_kind"])
    d["attempts"] = [AttemptRecord(**{**a, "cause": FailureKind(a["cause"])})
                      for a in d.get("attempts", [])]
    return JobStatus(**d)

def _call(ref, what: str):
    """ray.get traduciendo errores de dominio (llegan envueltos en RayTaskError)."""
    try:
        return ray.get(ref)
    except ray.exceptions.RayTaskError as e:
        if isinstance(e.cause, (JobNotFound, ArtifactNotFound)):
            raise type(e.cause)(what) from None
        if isinstance(e.cause, (InvalidJobSpec, UnsupportedJobSpec)):
            raise e.cause from None
        raise

class RayGateway(CiService):
    def __init__(self):
        cluster.connect()
        self._mgr = cluster.get_manager()
        self._blobs = RayBlobStore(get_or_create_store())

    def submit_job(self, spec: JobSpec) -> str:
        return _call(self._mgr.submit.remote(asdict(spec)), "submit")

    def get_job(self, job_id: str) -> JobStatus:
        return _to_status(_call(self._mgr.get.remote(job_id), job_id))

    def stream_logs(self, job_id: str, from_offset: int = 0) -> LogChunk:
         return LogChunk(**_call(self._mgr.logs.remote(job_id, from_offset), job_id))

    def list_jobs(self) -> List[JobStatus]:
        return [_to_status(d) for d in ray.get(self._mgr.list.remote())]
    
    def put_blob(self, data: bytes) -> str:
        return self._blobs.put(data)
    
    def get_artifact(self, job_id: str, task_id: str, path: str) -> bytes:
        what = f"{job_id}/{task_id}/{path}"
        ref = _call(self._mgr.artifact_ref.remote(job_id, task_id, path), what)
        try:
            return self._blobs.get(ref["sha256"])
        except BlobNotFound:
            raise ArtifactNotFound(f"{what} (blob lost: {ref['sha256'][:12]})") from None

    # --- utilidad de diagnostico (no es parte del contrato) ---
    def ping(self, n: int = 6, sleep_s: float = 1.0) -> dict:
        nodes = [{"node_id": x["NodeID"][:8], "alive": x["Alive"],
                  "resources": x["Resources"]} for x in ray.nodes()]
        hosts = ray.get([whoami.remote(sleep_s) for _ in range(n)])
        return {"nodes": nodes, "task_distribution": dict(Counter(hosts)), "artifact_store": self._blobs.stats()}
