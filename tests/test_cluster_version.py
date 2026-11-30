import os
import tempfile
import unittest

try:
    from ray_runtime.cluster import code_version
except ImportError:     # sin ray instalado
    code_version = None


@unittest.skipIf(code_version is None, "ray not installed")
class CodeVersionTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        os.makedirs(os.path.join(self.root, "domain"))
        os.makedirs(os.path.join(self.root, "gateway"))
        self.write("domain/a.py", "x = 1")

    def write(self, rel, text):
        with open(os.path.join(self.root, rel), "w") as f:
            f.write(text)

    def test_changes_when_actor_code_changes(self):
        before = code_version(self.root)
        self.write("domain/a.py", "x = 2")
        self.assertNotEqual(before, code_version(self.root))

    def test_stable_when_nothing_changes(self):
        self.assertEqual(code_version(self.root), code_version(self.root))

    def test_ignores_gateway_code_which_does_not_run_in_the_actor(self):
        before = code_version(self.root)
        self.write("gateway/api.py", "y = 1")
        self.assertEqual(before, code_version(self.root))

    def test_new_file_in_actor_package_changes_version(self):
        before = code_version(self.root)
        self.write("domain/b.py", "z = 1")
        self.assertNotEqual(before, code_version(self.root))


if __name__ == "__main__":
    unittest.main()
