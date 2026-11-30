import unittest

from api.job_status import JobSpec, JobState, TaskSpec, TaskState
from domain.i_runtime import AttemptResult, LogPart, Runtime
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

    live = {}

    def read_log(self, handle, from_offset=0):
        lines = self.live.get(handle, [])
        return LogPart(lines[from_offset:], max(len(lines), from_offset))

    def finish(self, task_id, status="OK", output="", artifacts=None, duration_s=0.0):
        self.results[task_id] = AttemptResult(status=status, output=output, node="n1",
                                              artifacts=artifacts or {}, duration_s=duration_s)


def _t(id, *deps, **kw):
    # comando distinto por tarea: la cache no debe unir tareas que estos tests tratan por separado
    return TaskSpec(id=id, command=f"cmd-{id}", deps=list(deps), **kw)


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


class LiveLogsTests(unittest.TestCase):
    def setUp(self):
        self.rt = ScriptedRuntime()
        self.rt.live = {}
        self.jm = JobManager(self.rt)

    def test_running_task_serves_live_lines_by_offset(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a")]))
        self.rt.live["a"] = ["1", "2"]
        c = self.jm.logs(job, 0, "a")
        self.assertEqual((c.lines, c.next_offset, c.finished, c.attempt), (["1", "2"], 2, False, 1))
        self.rt.live["a"] = ["1", "2", "3"]
        c = self.jm.logs(job, c.next_offset, "a")
        self.assertEqual((c.lines, c.next_offset, c.finished), (["3"], 3, False))

    def test_single_task_job_streams_without_naming_the_task(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a")]))
        self.rt.live["a"] = ["hola"]
        self.assertEqual(self.jm.logs(job).lines, ["hola"])

    def test_switch_to_final_log_keeps_the_offset_valid(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a")]))
        self.rt.live["a"] = ["1", "2"]
        off = self.jm.logs(job, 0, "a").next_offset
        self.rt.finish("a", output="1\n2\n3\n")
        c = self.jm.logs(job, off, "a")
        self.assertEqual((c.lines, c.next_offset, c.finished), (["3"], 3, True))

    def test_pending_task_has_no_lines_and_job_view_only_has_finished_tasks(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a"), _t("b", "a")]))
        self.rt.live["a"] = ["en vivo"]
        self.assertEqual(self.jm.logs(job, 0, "b").lines, [])
        self.assertEqual(self.jm.logs(job).lines, [])          # a sigue corriendo
        self.rt.finish("a", output="fin\n")
        self.assertEqual(self.jm.logs(job).lines, ["[a] fin"])

    def test_final_log_hash_and_truncation_flag_reach_the_task_status(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a")]))
        self.rt.results["a"] = AttemptResult(status="OK", output="x\n", log_sha256="ab" * 32,
                                             log_truncated=True)
        t = self.jm.get(job).tasks[0]
        self.assertEqual((t.log_sha256, t.log_truncated), ("ab" * 32, True))

    def test_runtime_without_live_logs_falls_back_to_final(self):
        rt = FakeRuntime()
        jm = JobManager(rt)
        job = jm.submit(JobSpec(tasks=[_t("a")]))
        c = jm.logs(job, 0, "a")
        self.assertEqual((c.lines, c.finished), ([], False))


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


class SandboxStreamingTests(unittest.TestCase):
    def test_output_arrives_while_the_command_is_still_running(self):
        import threading, time
        seen = []          # (instante, texto)
        t0 = time.time()
        done = threading.Event()

        def run():
            run_command("echo uno; sleep 1.5; echo dos", 10, "t",
                        on_output=lambda s: seen.append((time.time() - t0, s)))
            done.set()
        threading.Thread(target=run).start()
        time.sleep(0.8)
        self.assertFalse(done.is_set())              # el comando sigue vivo...
        self.assertEqual("".join(s for _, s in seen), "uno\n")   # ...y ya hay salida
        done.wait(5)
        self.assertEqual("".join(s for _, s in seen), "uno\ndos\n")

    def test_streamed_text_equals_final_output(self):
        chunks = []
        res = run_command("printf 'a\\nb'; echo c >&2", 10, "t", on_output=chunks.append)
        self.assertEqual("".join(chunks), res.output)
        self.assertEqual(res.output, "a\nbc\n")

    def test_python_is_unbuffered_by_default(self):
        chunks = []
        run_command("python3 -c \"print('hola'); import time; time.sleep(0.2)\"", 10, "t",
                    on_output=chunks.append)
        self.assertEqual("".join(chunks), "hola\n")

    def test_lines_before_timeout_are_kept(self):
        chunks = []
        res = run_command("echo antes; sleep 30", 1, "t", on_output=chunks.append)
        self.assertTrue(res.timed_out)
        self.assertEqual("".join(chunks), "antes\n")
        self.assertEqual(res.output, "antes\n")

    def test_truncation_keeps_draining_and_leaves_a_marker(self):
        from worker_exec import sandbox
        old = sandbox.MAX_OUTPUT
        sandbox.MAX_OUTPUT = 1000
        try:
            res = run_command("head -c 200000 /dev/zero | tr '\\0' x; echo", 10, "t")
        finally:
            sandbox.MAX_OUTPUT = old
        self.assertEqual(res.exit_code, 0)           # no se bloqueo por la tuberia llena
        self.assertTrue(res.truncated)
        self.assertTrue(res.output.startswith("x" * 1000))
        self.assertTrue(res.output.rstrip().endswith("bytes]"))
        self.assertIn("log truncated", res.output)
        self.assertLess(len(res.output), 1200)

    def test_a_failing_sink_does_not_stop_the_command(self):
        def boom(_):
            raise RuntimeError("sink down")
        res = run_command("echo a; echo b", 10, "t", on_output=boom)
        self.assertEqual((res.exit_code, res.output), (0, "a\nb\n"))
