import hashlib
import io
import tarfile
import unittest

try:
    from fastapi.testclient import TestClient
except ImportError:     # fastapi/httpx son opcionales para el resto de tests
    TestClient = None

from api.ci_service import CiService
from domain.i_runtime import AttemptResult, Runtime
from domain.job_manager import JobManager

if TestClient:
    from gateway.http_api import create_app


class InstantRuntime(Runtime):
    """Toda tarea termina OK al instante; si el comando contiene 'fail', falla."""
    def __init__(self):
        self.tasks = {}

    def submit_attempt(self, attempt_id, task, result_key=None, attempt_no=1):
        self.tasks[attempt_id] = task
        return attempt_id

    def poll(self, handle):
        t = self.tasks[handle]
        if "fail" in t.command:
            return AttemptResult(status="TASK_FAILED", exit_code=1, output="boom", node="n1")
        arts = {o: {"sha256": hashlib.sha256(o.encode()).hexdigest(), "size": 1} for o in t.outputs}
        return AttemptResult(status="OK", exit_code=0, output=f"ran {t.id}\nline2", node="n1",
                             artifacts=arts)


class MemService(CiService):
    def __init__(self):
        self.rt = InstantRuntime()
        self.jm = JobManager(self.rt)
        self.blobs = {}

    def submit_job(self, spec): return self.jm.submit(spec)
    def get_job(self, job_id): return self.jm.get(job_id)
    def stream_logs(self, job_id, from_offset=0, task_id=None): return self.jm.logs(job_id, from_offset, task_id)
    def list_jobs(self): return self.jm.list()

    def put_blob(self, data):
        h = hashlib.sha256(data).hexdigest()
        self.blobs[h] = data
        return h

    def get_artifact(self, job_id, task_id, path):
        return self.blobs[self.jm.artifact_ref(job_id, task_id, path)["sha256"]]


PIPELINE = b"""name: demo
tasks:
  - id: build
    command: make
    inputs: ["./src:src"]
  - id: test
    command: make test
    deps: [build]
"""


@unittest.skipIf(TestClient is None, "fastapi/httpx not installed")
class HttpApiTests(unittest.TestCase):
    def setUp(self):
        self.svc = MemService()
        self.c = TestClient(create_app(self.svc))

    def post(self, pipeline=PIPELINE, files=()):
        parts = [("pipeline", ("p.yaml", pipeline))] + [("files", f) for f in files]
        return self.c.post("/api/jobs", files=parts)

    def test_validate_returns_order_without_submitting(self):
        r = self.c.post("/api/validate", files={"pipeline": ("p.yaml", PIPELINE)})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["order"], ["build", "test"])
        self.assertEqual(self.svc.jm.list(), [])

    def test_invalid_pipeline_is_422_with_all_errors(self):
        bad = b"tasks:\n  - id: a\n    command: x\n    deps: [b]\n  - id: b\n    command: x\n    deps: [a]\n"
        r = self.c.post("/api/validate", files={"pipeline": ("p.yaml", bad)})
        self.assertEqual(r.status_code, 422)
        self.assertIn("cycle", r.json()["errors"][0])

    def test_submit_with_uploaded_input_then_poll(self):
        r = self.post(files=[("src/main.c", b"int main(){}")])
        self.assertEqual(r.status_code, 202)
        job_id = r.json()["job_id"]
        self.assertEqual(r.headers["location"], f"/api/jobs/{job_id}")
        job = self.c.get(f"/api/jobs/{job_id}").json()
        self.assertEqual(job["name"], "demo")
        self.assertEqual({t["id"]: t["state"] for t in job["tasks"]},
                         {"build": "SUCCEEDED", "test": "SUCCEEDED"})
        self.assertEqual(job["state"], "SUCCEEDED")
        # el input subido llego como blob con el contenido correcto
        (blob,) = self.svc.blobs.values()
        self.assertIn(b"int main(){}", blob)

    def test_local_input_not_uploaded_is_rejected_not_read_from_server_disk(self):
        r = self.post(files=[])
        self.assertEqual(r.status_code, 422)
        self.assertIn("not uploaded", r.json()["errors"][0])
        evil = PIPELINE.replace(b"./src:src", b"/etc:src")
        r = self.post(evil)
        self.assertEqual(r.status_code, 422)
        self.assertIn("absolute", r.json()["errors"][0])

    def test_upload_path_traversal_is_400(self):
        r = self.post(files=[("../x", b"1")])
        self.assertEqual(r.status_code, 400)

    def test_task_logs_with_offset_and_404s(self):
        job_id = self.post(files=[("src/a", b"1")]).json()["job_id"]
        r = self.c.get(f"/api/jobs/{job_id}/tasks/build/logs").json()
        self.assertEqual(r["lines"], ["ran build", "line2"])
        r = self.c.get(f"/api/jobs/{job_id}/tasks/build/logs?offset=1").json()
        self.assertEqual((r["lines"], r["finished"]), (["line2"], True))
        self.assertEqual(self.c.get("/api/jobs/nope").status_code, 404)
        self.assertEqual(self.c.get(f"/api/jobs/{job_id}/tasks/zzz/logs").status_code, 404)

    def test_list_is_newest_first_and_artifact_404(self):
        a = self.post(files=[("src/a", b"1")]).json()["job_id"]
        b = self.post(PIPELINE.replace(b"demo", b"second"), files=[("src/a", b"1")]).json()["job_id"]
        self.assertEqual({j["job_id"] for j in self.c.get("/api/jobs").json()}, {a, b})
        self.assertEqual(self.c.get(f"/api/jobs/{a}/tasks/build/artifacts/nothing").status_code, 404)

    def test_failed_task_marks_dependants_skipped(self):
        p = b"tasks:\n  - id: a\n    command: fail\n  - id: b\n    command: ok\n    deps: [a]\n"
        job = self.c.get(f"/api/jobs/{self.post(p).json()['job_id']}").json()
        self.assertEqual({t['id']: t['state'] for t in job["tasks"]}, {"a": "FAILED_TASK", "b": "SKIPPED"})
        self.assertEqual(job["state"], "FAILED_TASK")


if __name__ == "__main__":
    unittest.main()
