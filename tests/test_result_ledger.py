import unittest

from domain.result_ledger import ResultLedger


class ResultLedgerTests(unittest.TestCase):
    def setUp(self):
        self.ledger = ResultLedger()

    def test_committed_result_is_returned_idempotently(self):
        key = "job:build"
        result = {"status": "OK", "artifacts": {"out": {"sha256": "abc", "size": 1}}}
        self.assertEqual(self.ledger.prepare_attempt(key, "job-build-a1", 1), {"ready": True})
        first = self.ledger.commit_result(key, "job-build-a1", 1, result)
        duplicate = self.ledger.commit_result(key, "job-build-a1", 1, {"status": "different"})
        self.assertEqual(first["committed"], duplicate["committed"])
        self.assertFalse(first["duplicate"])
        self.assertTrue(duplicate["duplicate"])

    def test_new_attempt_epoch_rejects_late_old_commit(self):
        key = "job:build"
        self.ledger.prepare_attempt(key, "job-build-a1", 1)
        self.ledger.prepare_attempt(key, "job-build-a2", 2)
        stale = self.ledger.commit_result(key, "job-build-a1", 1, {"status": "OK"})
        self.assertEqual(stale, {"stale": True})
        committed = self.ledger.commit_result(key, "job-build-a2", 2, {"status": "OK"})
        self.assertEqual(committed["committed"]["attempt_id"], "job-build-a2")

    def test_retry_after_commit_replays_without_starting_new_epoch(self):
        key = "job:build"
        self.ledger.prepare_attempt(key, "job-build-a1", 1)
        expected = self.ledger.commit_result(key, "job-build-a1", 1, {"status": "OK"})
        retry = self.ledger.prepare_attempt(key, "job-build-a2", 2)
        self.assertEqual(retry["committed"], expected["committed"])


if __name__ == "__main__":
    unittest.main()
