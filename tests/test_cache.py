import unittest

from api.job_status import ArtifactRef, JobSpec, JobState, Resources, TaskSpec
from domain.job_manager import JobManager
from domain.pipeline import parse_pipeline
from domain.spec_error import InvalidJobSpec
from tests.test_job_manager import ScriptedRuntime


def _t(id, *deps, **kw):
    kw.setdefault("command", "build")
    return TaskSpec(id=id, deps=list(deps), **kw)


def _file(sha):
    return ArtifactRef(path="src", sha256=sha, size=1)


ART = {"out": {"sha256": "a" * 64, "size": 3}}


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.rt = ScriptedRuntime()
        self.jm = JobManager(self.rt)

    def run_job(self, tasks, **kw):
        """Ejecuta un job completo: cada tarea que se lanza termina OK al momento."""
        self.rt.submitted.clear()
        self.rt.results.clear()
        job = self.jm.submit(JobSpec(tasks=tasks, **kw))
        for _ in range(10):
            for tid in list(self.rt.submitted):
                self.rt.finish(tid, output=f"ran {tid}", artifacts=dict(ART))
            if self.jm.get(job).state is not JobState.RUNNING:
                break
        return job

    def states(self, job):
        return {t.id: t.state.value for t in self.jm.get(job).tasks}

    def test_identical_second_submit_is_all_cached_without_touching_the_runtime(self):
        dag = lambda: [_t("a", outputs=["out"]), _t("b", "a", command="test")]  # noqa: E731
        self.run_job(dag())
        job = self.run_job(dag())
        self.assertEqual(self.rt.submitted, {})
        self.assertEqual(self.states(job), {"a": "CACHED", "b": "CACHED"})
        st = self.jm.get(job)
        self.assertEqual(st.state, JobState.SUCCEEDED)        # nada mas submit: sin polling
        self.assertEqual((st.cache_hits, st.cache_misses), (2, 0))

    def test_hit_reuses_exit_code_logs_and_artifacts(self):
        self.run_job([_t("a", outputs=["out"])])
        job = self.run_job([_t("a", outputs=["out"])])
        t = self.jm.get(job).tasks[0]
        self.assertEqual(t.artifacts, ART)
        self.assertEqual(t.exit_code, None)    # el de la ejecucion original (el fake no lo fija)
        self.assertTrue(t.cached_from)
        self.assertEqual(self.jm.logs(job, task_id="a").lines, ["ran a"])
        self.assertTrue(self.jm.logs(job, task_id="a").finished)

    def test_changing_an_input_invalidates_only_that_task_and_its_dependants(self):
        dag = lambda sha: [_t("a", inputs=[_file(sha)]), _t("b", "a"),        # noqa: E731
                           _t("c", inputs=[_file("c" * 64)])]
        self.run_job(dag("1" * 64))
        job = self.run_job(dag("2" * 64))
        self.assertEqual(self.states(job), {"a": "SUCCEEDED", "b": "SUCCEEDED", "c": "CACHED"})
        self.assertEqual(set(self.rt.submitted), {"a", "b"})

    def test_changing_command_env_or_resources_misses(self):
        self.run_job([_t("a")])
        for change in ({"command": "other"}, {"env": {"X": "1"}},
                       {"resources": Resources(cpus=2)}):
            job = self.run_job([_t("a", **change)])
            self.assertEqual(self.states(job), {"a": "SUCCEEDED"}, change)

    def test_identical_tasks_in_one_job_run_once(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a1"), _t("a2"), _t("a3")]))
        self.assertEqual(len(self.rt.submitted), 1)           # las otras esperan al resultado
        self.rt.finish("a1", output="x")
        self.assertEqual(self.states(job), {"a1": "SUCCEEDED", "a2": "CACHED", "a3": "CACHED"})
        st = self.jm.get(job)
        self.assertEqual((st.cache_hits, st.cache_misses), (2, 1))

    def test_failures_are_never_cached_and_waiters_then_run(self):
        job = self.jm.submit(JobSpec(tasks=[_t("a1"), _t("a2")]))
        self.rt.finish("a1", "TASK_FAILED")
        self.assertEqual(self.states(job)["a1"], "FAILED_TASK")
        self.assertIn("a2", self.rt.submitted)                # no heredo el fallo: se ejecuta
        self.rt.finish("a2", "TASK_FAILED")
        self.assertEqual(self.states(job)["a2"], "FAILED_TASK")
        self.rt.submitted.clear(); self.rt.results.clear()
        again = self.jm.submit(JobSpec(tasks=[_t("a1")]))
        self.assertEqual(self.states(again)["a1"], "RUNNING")   # el fallo no quedo en la cache

    def test_cache_false_runs_always_and_is_not_stored(self):
        self.run_job([_t("a", cache=False)])
        job = self.run_job([_t("a", cache=False)])
        self.assertEqual(self.states(job), {"a": "SUCCEEDED"})
        st = self.jm.get(job)
        self.assertEqual((st.cache_hits, st.cache_misses), (0, 0))
        self.assertIsNone(st.tasks[0].cache_key)
        # ...y tampoco lo aprovecha una tarea identica que si cachea
        self.assertEqual(self.states(self.run_job([_t("a")])), {"a": "SUCCEEDED"})

    def test_no_cache_flag_bypasses_lookup_for_every_task(self):
        self.run_job([_t("a")])
        job = self.run_job([_t("a")], no_cache=True)
        self.assertEqual(self.states(job), {"a": "SUCCEEDED"})

    def test_dependants_of_an_uncached_task_key_on_its_real_outputs(self):
        def dag():
            return [_t("a", cache=False, outputs=["out"]), _t("b", "a", uses=["a:out"])]
        self.run_job(dag())
        # `a` se vuelve a ejecutar y esta vez produce OTRO contenido -> `b` no puede ser hit
        self.rt.submitted.clear(); self.rt.results.clear()
        job = self.jm.submit(JobSpec(tasks=dag()))
        self.rt.finish("a", artifacts={"out": {"sha256": "b" * 64, "size": 3}})
        self.assertEqual(self.states(job), {"a": "SUCCEEDED", "b": "RUNNING"})
        # con el mismo contenido que la vez anterior, si
        self.rt.submitted.clear(); self.rt.results.clear()
        job = self.jm.submit(JobSpec(tasks=dag()))
        self.rt.finish("a", artifacts=dict(ART))
        self.assertEqual(self.states(job)["b"], "CACHED")

    def test_entry_whose_blobs_vanished_is_discarded(self):
        self.run_job([_t("a", outputs=["out"])])
        self.rt.blobs_available = lambda hashes: False
        job = self.run_job([_t("a", outputs=["out"])])
        self.assertEqual(self.states(job), {"a": "SUCCEEDED"})

    def test_task_id_does_not_change_the_key(self):
        self.run_job([_t("a")])
        self.assertEqual(self.states(self.run_job([_t("renamed")])), {"renamed": "CACHED"})


class CacheSpecTests(unittest.TestCase):
    def test_pipeline_accepts_cache_flag(self):
        spec = parse_pipeline({"tasks": [{"id": "a", "command": "x", "cache": False},
                                         {"id": "b", "command": "x"}]})
        self.assertEqual([t.cache for t in spec.tasks], [False, True])

    def test_cache_must_be_boolean(self):
        with self.assertRaises(InvalidJobSpec):
            parse_pipeline({"tasks": [{"id": "a", "command": "x", "cache": "no"}]})


if __name__ == "__main__":
    unittest.main()
