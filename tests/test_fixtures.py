import glob
import os
import re
import unittest

from api.job_status import ArtifactRef
from domain.dag import validate_job
from domain.pipeline import load_pipeline

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")
NUMBERED = sorted(glob.glob(os.path.join(FIXTURES, "[0-9][0-9]_*.yaml")))


class FixtureTests(unittest.TestCase):
    def test_there_are_twenty_one_numbered_cases(self):
        self.assertEqual(len(NUMBERED), 21)

    def test_every_numbered_fixture_is_a_valid_pipeline(self):
        for path in NUMBERED:
            with self.subTest(os.path.basename(path)):
                spec = load_pipeline(path, upload=lambda local, dest: ArtifactRef(dest, "0" * 64))
                order = validate_job(spec)
                self.assertGreaterEqual(len(order), 2)
                self.assertTrue(spec.name)

    def test_every_numbered_fixture_documents_its_expected_result(self):
        for path in NUMBERED:
            with self.subTest(os.path.basename(path)):
                head = open(path, encoding="utf-8").read().split("tasks:")[0]
                self.assertRegex(head, r"(?m)^# Esperado: ")
                self.assertRegex(head, r"(?m)^# Requiere: ")

    def test_fixtures_are_self_contained(self):
        # sin `inputs` locales: se pueden subir desde la web sin carpeta adjunta
        for path in NUMBERED:
            with self.subTest(os.path.basename(path)):
                self.assertIsNone(re.search(r"(?m)^\s+inputs:", open(path, encoding="utf-8").read()))


if __name__ == "__main__":
    unittest.main()
