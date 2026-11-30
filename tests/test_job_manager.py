import unittest

from api.job_status import JobSpec, JobState, TaskSpec, TaskState
from domain.i_runtime import AttemptResult, Runtime
from domain.job_manager import JobManager
from domain.spec_error import InvalidJobSpec
from worker_exec.sandbox import run_command


class FakeRuntime(Runtime):
    def __init__(self):
        self.submitted = []

    def submit_attempt(self, attempt_id, task):
        self.submitted.append(task)
        return attempt_id

    def poll(self, handle):
        return None


class ScriptedRuntime(Runtime):
    """Cada tarea termina cuando el test lo decide: `finish("a", "OK")`."""
    def __init__(self):
        self.submitted = {}      # task id -> TaskSpec lanzado
        self.results = {}

    def submit_attempt(self, attempt_id, task):
        self.submitted[task.id] = task
        return task.id

    def poll(self, handle):
        return self.results.get(handle)

    def finish(self, task_id, status="OK", output="", artifacts=None, duration_s=0.0):
        self.results[task_id] = AttemptResult(status=status, output=output, node="n1",
                                              artifacts=artifacts or {}, duration_s=duration_s)


def _t(id, *deps, **kw):
    return TaskSpec(id=id, command="x", deps=list(deps), **kw)


class DagSchedulerTests(unittest.TestCase):
    def setUp(self):
        self.rt = ScriptedRuntime()
        self.jm = JobManager(self.rt)

    def states(self, job):
        return {t.id: t.state.value for t in self.jm.get(job).tasks}

    def test_only_ready_tasks_start_and_dependants_wait(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b", "a"), _t("c")]))
        self.assertEqual(set(self.rt.submitted), {"a", "c"})
        self.assertEqual(self.states(job)["b"], "PENDING")
        self.rt.finish("a")
        self.assertEqual(self.states(job)["b"], "RUNNING")
        self.assertIn("b", self.rt.submitted)

    def test_diamond_joins_only_after_both_branches(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b", "a"), _t("c", "a"), _t("d", "b", "c")]))
        self.rt.finish("a"); self.rt.finish("b")
        self.jm.get(job)
        self.assertNotIn("d", self.rt.submitted)
        self.rt.finish("c")
        self.jm.get(job)
        self.assertIn("d", self.rt.submitted)

    def test_failure_skips_dependants_but_not_independent_tasks(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b", "a"), _t("c", "b"), _t("lint")]))
        self.rt.finish("a", "TASK_FAILED"); self.rt.finish("lint")
        self.assertEqual(self.states(job),
                         {"a": "FAILED_TASK", "b": "SKIPPED", "c": "SKIPPED", "lint": "SUCCEEDED"})
        self.assertEqual(self.jm.get(job).state, JobState.FAILED_TASK)
        self.assertNotIn("b", self.rt.submitted)

    def test_infra_failure_dominates_job_state(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b")]))
        self.rt.finish("a", "TASK_FAILED"); self.rt.finish("b", "INFRA_FAILED")
        self.assertEqual(self.jm.get(job).state, JobState.FAILED_INFRA)

    def test_all_ok_succeeds(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b", "a")]))
        self.rt.finish("a"); self.rt.finish("b")
        st = self.jm.get(job)
        self.assertEqual(st.state, JobState.SUCCEEDED)
        self.assertIsNotNone(st.finished_at)

    def test_uses_resolves_dependency_artifact_into_inputs(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a", outputs=["dist"]),
                                            _t("b", "a", uses=["a:dist"])]))
        self.rt.finish("a", artifacts={"dist": {"sha256": "ab" * 32, "size": 7}})
        self.jm.get(job)
        (ref,) = self.rt.submitted["b"].inputs
        self.assertEqual((ref.path, ref.sha256, ref.size), ("dist", "ab" * 32, 7))
        self.assertEqual(self.jm.artifact_ref(job, "a", "dist")["size"], 7)

    def test_task_duration_is_the_workers_not_the_polling_time(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b")]))
        self.rt.finish("a", duration_s=1.5)
        self.rt.finish("b", "INFRA_FAILED")      # sin medida: no se inventa
        by_id = {t.id: t.duration_s for t in self.jm.get(job).tasks}
        self.assertEqual(by_id, {"a": 1.5, "b": None})

    def test_job_logs_are_append_only_in_finish_order(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b")]))
        self.rt.finish("b", output="from b")
        first = self.jm.logs(job)
        self.assertEqual(first.lines, ["[b] from b"])
        self.rt.finish("a", output="from a")
        rest = self.jm.logs(job, first.next_offset)
        self.assertEqual(rest.lines, ["[a] from a"])
        self.assertTrue(rest.finished)
        self.assertEqual(self.jm.logs(job, task_id="a").lines, ["from a"])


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


class SandboxEnvTests(unittest.TestCase):
    def test_env_reaches_the_command(self):
        res = run_command("echo $GREETING", 10, "t", env={"GREETING": "hola"})
        self.assertEqual(res.output.strip(), "hola")
