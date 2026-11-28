import unittest

from api.job_status import JobSpec, TaskSpec
from domain.i_runtime import Runtime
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


class SandboxEnvTests(unittest.TestCase):
    def test_env_reaches_the_command(self):
        res = run_command("echo $GREETING", 10, "t", env={"GREETING": "hola"})
        self.assertEqual(res.output.strip(), "hola")
