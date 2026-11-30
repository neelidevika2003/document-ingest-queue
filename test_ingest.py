import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from ingest import claim, connect, enqueue, finish, process_one, status


class QueueTests(unittest.TestCase):
    def setUp(self):
        path = Path(self.enterContext(TemporaryDirectory())) / "jobs.db"
        self.db = self.enterContext(closing(connect(path)))
        self.other = self.enterContext(closing(connect(path)))

    def test_duplicate_after_completion(self):
        key = enqueue(self.db, b"A A b")
        self.assertTrue(process_one(self.db))
        self.assertEqual(enqueue(self.other, b"A A b"), key)
        self.assertFalse(process_one(self.other))
        self.assertEqual(status(self.db)[0]["result"]["top_terms"], [["a", 2], ["b", 1]])

    def test_lease_recovery_and_obsolete_worker(self):
        key = enqueue(self.db, b"report")
        _, _, first = claim(self.db, 100)
        self.assertIsNone(claim(self.other, 110))
        _, _, second = claim(self.other, 130)
        self.assertFalse(finish(self.db, key, first, {"bad": True}))
        self.assertTrue(finish(self.other, key, second, {"ok": True}))
        self.assertEqual(status(self.db)[0]["attempts"], 2)

    def test_bad_input_ends_once(self):
        enqueue(self.db, b"\xff")
        self.assertTrue(process_one(self.other))
        self.assertEqual(status(self.db)[0]["error"], "invalid_utf8")
        self.assertFalse(process_one(self.db))

    def test_input_limit(self):
        with self.assertRaises(ValueError):
            enqueue(self.db, b"x" * 1_000_001)
