import os
import unittest

from api.job_status import JobSpec, Resources, TaskSpec
from domain.dag import topological_order, validate_job
from domain.pipeline import load_pipeline, parse_memory, parse_pipeline, parse_pipeline_text
from domain.spec_error import InvalidJobSpec

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "pipeline.yaml")


def T(id, deps=(), **kw):
    return TaskSpec(id=id, command=f"echo {id}", deps=list(deps), **kw)


def errors_of(*tasks, **kw):
    with_ctx = JobSpec(tasks=list(tasks), **kw)
    try:
        validate_job(with_ctx)
    except InvalidJobSpec as e:
        return e.errors
    return []


class ValidationTests(unittest.TestCase):
    def test_legacy_single_command_becomes_main_task(self):
        order = validate_job(JobSpec(command="echo hi", outputs=["out"]))
        self.assertEqual([t.id for t in order], ["main"])
        self.assertEqual(order[0].outputs, ["out"])

    def test_empty_legacy_command_rejected(self):
        with self.assertRaises(InvalidJobSpec):
            validate_job(JobSpec())

    def test_duplicate_ids(self):
        self.assertTrue(any("duplicate task id: a" in e for e in errors_of(T("a"), T("a"))))

    def test_unknown_dependency(self):
        self.assertTrue(any("unknown dependency 'zz'" in e for e in errors_of(T("a", ["zz"]))))

    def test_self_dependency(self):
        self.assertTrue(any("depends on itself" in e for e in errors_of(T("a", ["a"]))))

    def test_cycle_message_names_the_cycle(self):
        errs = errors_of(T("a", ["c"]), T("b", ["a"]), T("c", ["b"]))
        self.assertEqual(len(errs), 1)
        self.assertIn("dependency cycle", errs[0])
        for name in "abc":
            self.assertIn(name, errs[0])

    def test_cycle_hidden_behind_valid_prefix(self):
        errs = errors_of(T("root"), T("a", ["root", "b"]), T("b", ["a"]))
        self.assertIn("dependency cycle", errs[0])

    def test_all_errors_reported_at_once(self):
        errs = errors_of(T("a", ["nope"]), TaskSpec(id="b", command="", timeout_s=0))
        self.assertGreaterEqual(len(errs), 3)

    def test_resources(self):
        self.assertTrue(errors_of(T("a", resources=Resources(cpus=0))))
        self.assertTrue(errors_of(T("a", resources=Resources(memory_mb=-1))))
        self.assertFalse(errors_of(T("a", resources=Resources(cpus=0.5, memory_mb=256))))

    def test_bad_ids_outputs_env(self):
        self.assertTrue(errors_of(T("bad id")))
        self.assertTrue(errors_of(T("a", outputs=["../x"])))
        self.assertTrue(errors_of(T("a", env={"1X": "v"})))

    def test_uses_must_point_to_declared_output_of_a_dep(self):
        a = T("a", outputs=["out"])
        self.assertFalse(errors_of(a, T("b", ["a"], uses=["a:out"])))
        self.assertTrue(errors_of(a, T("b", ["a"], uses=["a:other"])))
        self.assertTrue(errors_of(a, T("b", uses=["a:out"])))     # no es dep
        self.assertTrue(errors_of(a, T("b", ["a"], uses=["out"])))  # formato

    def test_mixing_flat_fields_and_tasks_rejected(self):
        self.assertTrue(errors_of(T("a"), command="echo x"))


class TopologicalOrderTests(unittest.TestCase):
    def ids(self, *tasks):
        return [t.id for t in topological_order(list(tasks))]

    def test_respects_dependencies_regardless_of_declaration_order(self):
        self.assertEqual(self.ids(T("c", ["b"]), T("b", ["a"]), T("a")), ["a", "b", "c"])

    def test_diamond_is_stable(self):
        order = self.ids(T("a"), T("b", ["a"]), T("c", ["a"]), T("d", ["b", "c"]))
        self.assertEqual(order, ["a", "b", "c", "d"])

    def test_independent_tasks_keep_declaration_order(self):
        self.assertEqual(self.ids(T("z"), T("m"), T("a")), ["z", "m", "a"])

    def test_every_task_after_its_deps(self):
        tasks = [T("e", ["c", "d"]), T("d", ["b"]), T("c", ["a"]), T("b", ["a"]), T("a")]
        pos = {t.id: i for i, t in enumerate(topological_order(tasks))}
        for t in tasks:
            for d in t.deps:
                self.assertLess(pos[d], pos[t.id])

    def test_cycle_raises(self):
        with self.assertRaises(InvalidJobSpec):
            topological_order([T("a", ["b"]), T("b", ["a"])])


class PipelineTests(unittest.TestCase):
    def test_unquoted_retry_on_key_is_parsed_as_a_string(self):
        spec = parse_pipeline_text("""
tasks:
  - id: build
    command: echo ok
    retry: {on: [NETWORK], max: 1, backoff_s: 0.1}
""")
        self.assertEqual([kind.value for kind in spec.tasks[0].retry.on], ["NETWORK"])

    def test_yaml_with_five_tasks_parses_and_validates(self):
        spec = load_pipeline(FIXTURE)
        self.assertEqual(spec.client_request_id, "demo-pipeline")
        self.assertEqual(len(spec.tasks), 5)
        order = [t.id for t in validate_job(spec)]
        self.assertEqual(order, ["checkout", "compile", "unit-tests", "lint", "package"])
        compile_ = spec.tasks[1]
        self.assertEqual(compile_.env, {"CC": "gcc", "JOBS": "4"})
        self.assertEqual((compile_.resources.cpus, compile_.resources.memory_mb), (2.0, 1024))

    def test_json_is_accepted(self):
        spec = parse_pipeline({"tasks": [{"id": "a", "command": "true"}]})
        self.assertEqual(spec.tasks[0].timeout_s, 60)

    def test_task_pin_is_parsed_and_validated(self):
        spec = parse_pipeline({"tasks": [{"id": "build", "command": "make",
                                           "pin": "ray-worker-2"}]})
        self.assertEqual(spec.tasks[0].pin, "ray-worker-2")
        with self.assertRaises(InvalidJobSpec):
            parse_pipeline({"tasks": [{"id": "build", "command": "make", "pin": " "}]})

    def test_legacy_job_pin_becomes_main_task_pin(self):
        spec = JobSpec(command="make", pin="ray-worker-1")
        self.assertEqual(validate_job(spec)[0].pin, "ray-worker-1")

    def test_cycle_in_file_is_rejected_with_clear_error(self):
        doc = {"tasks": [{"id": "a", "command": "x", "deps": ["b"]},
                         {"id": "b", "command": "x", "deps": ["a"]}]}
        with self.assertRaises(InvalidJobSpec) as cm:
            parse_pipeline(doc)
        self.assertIn("dependency cycle: a -> b -> a", str(cm.exception))

    def test_unknown_field_is_a_typo_not_silently_ignored(self):
        with self.assertRaises(InvalidJobSpec) as cm:
            parse_pipeline({"tasks": [{"id": "a", "command": "x", "dep": ["b"]}]})
        self.assertIn("unknown field 'dep'", str(cm.exception))

    def test_shape_errors(self):
        for doc in (None, [], {"tasks": []}, {"tasks": ["x"]}, {"tasks": [{"id": "a"}]}):
            with self.assertRaises(InvalidJobSpec):
                parse_pipeline(doc)

    def test_local_inputs_uploaded_only_after_validation(self):
        calls = []
        bad = {"tasks": [{"id": "a", "command": "x", "deps": ["ghost"], "inputs": ["./src:src"]}]}
        with self.assertRaises(InvalidJobSpec):
            parse_pipeline(bad, upload=lambda *a: calls.append(a))
        self.assertEqual(calls, [])

        from api.job_status import ArtifactRef
        ok = {"tasks": [{"id": "a", "command": "x", "inputs": ["./src:code"]}]}
        spec = parse_pipeline(ok, upload=lambda l, d: ArtifactRef(d, "ab" * 32, 1))
        self.assertEqual(spec.tasks[0].inputs[0].path, "code")

    def test_memory_units(self):
        self.assertEqual(parse_memory("512MB"), 512)
        self.assertEqual(parse_memory("2g"), 2048)
        self.assertEqual(parse_memory("1.5GB"), 1536)
        self.assertEqual(parse_memory(256), 256)
        for bad in ("lots", "-1", True):
            with self.assertRaises(ValueError):
                parse_memory(bad)


class SerializationTests(unittest.TestCase):
    def test_roundtrip_through_dict_as_used_by_the_gateway(self):
        from dataclasses import asdict
        spec = load_pipeline(FIXTURE)
        self.assertEqual(JobSpec.from_dict(asdict(spec)), spec)

    def test_v1_dict_still_loads(self):
        spec = JobSpec.from_dict({"command": "echo", "timeout_s": 5})
        self.assertEqual(spec.tasks, [])

    def test_invalid_spec_survives_pickling(self):
        import pickle
        e = pickle.loads(pickle.dumps(InvalidJobSpec(["a", "b"])))
        self.assertEqual(e.errors, ["a", "b"])


if __name__ == "__main__":
    unittest.main()
