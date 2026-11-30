import unittest
import tempfile
import os

from api.job_status import FailureKind, JobSpec, JobState, RetryPolicy, TaskSpec
from domain.i_runtime import AttemptResult, Runtime
from domain.job_manager import JobManager
from domain.spec_error import InvalidJobSpec, UnsupportedJobSpec
from worker_exec.sandbox import run_command


class FakeRuntime(Runtime):
    def __init__(self):
        self.submitted = []

    def submit_attempt(self, attempt_id, task):
        self.submitted.append(task)
        return attempt_id

    def poll(self, handle):
        return None


class JobManagerTests(unittest.TestCase):
    def setUp(self):
        self.rt = FakeRuntime()
        self.jm = JobManager(self.rt)

    def test_v1_submit_unchanged(self):
        job = self.jm.submit(JobSpec(command="echo hi"))
        self.assertEqual(self.jm.get(job).task_id, "main")
        self.assertEqual(self.rt.submitted[0].command, "echo hi")

    def test_single_task_pipeline_uses_its_id(self):
        job = self.jm.submit(JobSpec(tasks=[TaskSpec(id="build", command="make")]))
        self.assertEqual(self.jm.get(job).task_id, "build")

    def test_invalid_spec_rejected_before_reaching_runtime(self):
        with self.assertRaises(InvalidJobSpec):
            self.jm.submit(JobSpec(tasks=[TaskSpec(id="a", command="x", deps=["b"]),
                                          TaskSpec(id="b", command="x", deps=["a"])]))
        self.assertEqual(self.rt.submitted, [])

    def test_multi_task_valid_spec_is_explicitly_unsupported(self):
        with self.assertRaises(UnsupportedJobSpec):
            self.jm.submit(JobSpec(tasks=[TaskSpec(id="a", command="x"),
                                          TaskSpec(id="b", command="x", deps=["a"])]))

    def test_worker_failure_retries_and_records_both_attempts(self):
        class ScriptedRuntime(FakeRuntime):
            def __init__(self):
                super().__init__()
                self.results = [AttemptResult("WORKER_FAILED", node="worker-1", duration_s=1.2,
                                              detail="worker died"),
                                AttemptResult("OK", node="worker-2", duration_s=0.4)]
            def poll(self, handle):
                return self.results.pop(0) if self.results else None

        rt = ScriptedRuntime()
        jm = JobManager(rt)
        job = jm.submit(JobSpec(tasks=[TaskSpec(id="build", command="make",
            retry=RetryPolicy(on=[FailureKind.WORKER], max=1, backoff_s=0))]))
        status = jm.get(job)
        self.assertEqual(status.state, JobState.FAILED_INFRA)
        self.assertTrue(status.retrying)
        status = jm.get(job)  # el backoff ya vencio; el scheduler envia el intento 2
        self.assertEqual(status.state, JobState.RUNNING)
        self.assertFalse(status.retrying)
        status = jm.get(job)
        self.assertEqual(status.state, JobState.SUCCEEDED)
        self.assertEqual([a.node for a in status.attempts], ["worker-1", "worker-2"])
        self.assertEqual([a.cause for a in status.attempts], [FailureKind.WORKER, FailureKind.NONE])

    def test_task_failure_is_not_retried_by_default(self):
        class FailedRuntime(FakeRuntime):
            def poll(self, handle):
                return AttemptResult("TASK_FAILED", exit_code=1, node="worker-1")

        rt = FailedRuntime()
        jm = JobManager(rt)
        job = jm.submit(JobSpec(command="exit 1"))
        status = jm.get(job)
        self.assertEqual(status.state, JobState.FAILED_TASK)
        self.assertEqual(len(status.attempts), 1)
        self.assertEqual(status.attempts[0].cause, FailureKind.TASK)


class SandboxEnvTests(unittest.TestCase):
    def test_env_reaches_the_command(self):
        with tempfile.TemporaryDirectory() as work_root:
            command = "echo %GREETING%" if os.name == "nt" else "echo $GREETING"
            res = run_command(command, 10, "t", work_root=work_root,
                              env={"GREETING": "hola"})
        self.assertEqual(res.output.strip(), "hola")
