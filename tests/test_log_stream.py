import threading
import time
import unittest

from domain.log_store import LogStore, split_lines
from worker_exec.log_sink import BatchedSink


class LogStoreTests(unittest.TestCase):
    def test_only_complete_lines_are_visible_until_close(self):
        s = LogStore()
        s.append("a", "uno\ndo")
        self.assertEqual(s.read("a"), (["uno"], 1, False))
        s.append("a", "s\ntres")
        self.assertEqual(s.read("a"), (["uno", "dos"], 2, False))
        s.close("a")
        self.assertEqual(s.read("a"), (["uno", "dos", "tres"], 3, True))

    def test_offsets_are_stable_and_incremental(self):
        s = LogStore()
        s.append("a", "1\n2\n")
        lines, nxt, _ = s.read("a", 0)
        s.append("a", "3\n")
        self.assertEqual(s.read("a", nxt), (["3"], 3, False))
        self.assertEqual(s.read("a", 3), ([], 3, False))

    def test_attempts_do_not_mix(self):
        s = LogStore()
        s.append("j-t-a1", "primero\n")
        s.append("j-t-a2", "segundo\n")
        self.assertEqual(s.read("j-t-a1")[0], ["primero"])
        self.assertEqual(s.read("j-t-a2")[0], ["segundo"])

    def test_unknown_key_is_empty_and_open_and_drop_forgets(self):
        s = LogStore()
        self.assertEqual(s.read("nada", 5), ([], 5, False))
        s.append("a", "x\n")
        s.drop("a")
        self.assertEqual(s.read("a"), ([], 0, False))

    def test_writes_after_close_are_ignored(self):
        s = LogStore()
        s.close("a")
        s.append("a", "tarde\n")
        self.assertEqual(s.read("a"), ([], 0, True))

    def test_split_lines_matches_the_store(self):
        for text in ["", "a", "a\n", "a\nb", "a\n\nb\n", "x\ry\n"]:
            s = LogStore()
            s.append("k", text)
            s.close("k")
            self.assertEqual(s.read("k")[0], split_lines(text), repr(text))


class BatchedSinkTests(unittest.TestCase):
    def test_groups_writes_and_flushes_on_close_in_order(self):
        sent = []
        sink = BatchedSink(sent.append, interval_s=10)
        for i in range(100):
            sink.write(f"{i}\n")
        self.assertEqual(sent, [])                  # nada de una llamada por linea
        sink.close()
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0].split(), [str(i) for i in range(100)])

    def test_periodic_flush_delivers_without_waiting_for_close(self):
        sent = []
        sink = BatchedSink(sent.append, interval_s=0.05)
        sink.write("a\n")
        time.sleep(0.3)
        self.assertEqual("".join(sent), "a\n")
        sink.close()

    def test_big_buffer_flushes_early(self):
        sent = []
        sink = BatchedSink(sent.append, interval_s=10, max_chars=10)
        sink.write("x" * 11)
        self.assertEqual(sent, ["x" * 11])
        sink.close()

    def test_failing_send_does_not_raise(self):
        def boom(_):
            raise RuntimeError("actor muerto")
        sink = BatchedSink(boom, interval_s=10)
        sink.write("a\n")
        sink.close()


if __name__ == "__main__":
    unittest.main()
