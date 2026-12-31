import hashlib
import shutil
import tempfile
import unittest
from pathlib import Path

from observer import Observer, corpus


class ObserverTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.outputs = {r: base / r for r in ("archive", "crypto")}
        self.exchange = base / "exchange"
        for path in [*self.outputs.values(), self.exchange]:
            path.mkdir()
        self.data = base / "corpus"
        self.row, = corpus(self.data, self.outputs, 41, [1024])
        self.monitor = Observer([self.row], self.outputs)
        self.monitor.publish(self.row, self.data, self.exchange)
        self.file = self.exchange / self.row["name"]
        self.target = self.outputs["archive"] / self.file.name

    def test_both_required(self):
        shutil.copyfile(self.file, self.target)
        self.monitor.scan()
        self.assertEqual(self.monitor.summary()["missing"], [("crypto", self.file.name)])
        self.assertFalse(self.monitor.summary()["ok"])
        shutil.copyfile(self.file, self.outputs["crypto"] / self.file.name)
        self.monitor.scan()
        self.monitor.scan()
        summary = self.monitor.summary()
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["verified_bytes"], 2048)
        self.assertEqual(len(summary["latency_ns"]), 1)

    def test_partial_and_fix(self):
        self.target.write_bytes(b"partial")
        self.monitor.scan()
        shutil.copyfile(self.file, self.target)
        self.monitor.scan()
        self.assertEqual(self.monitor.summary()["failures"], ["corrupt", "late_fix"])

    def test_duplicate_after_consumption(self):
        shutil.copyfile(self.file, self.target)
        self.monitor.scan()
        self.target.unlink()
        self.monitor.scan()
        shutil.copyfile(self.file, self.target)
        self.monitor.scan()
        self.assertEqual(self.monitor.summary()["failures"], ["duplicate"])

    def test_reject_ambiguous_names(self):
        with self.assertRaises(ValueError):
            Observer([self.row, dict(self.row, id=1)], self.outputs)

    def test_wrong_bytes_same_size(self):
        self.target.write_bytes(b"0" * 1024)
        self.monitor.scan()
        self.assertEqual(self.monitor.summary()["failures"], ["corrupt"])

    def test_generator_reproducibility(self):
        other, = corpus(self.data.parent / "other", self.outputs, 41, [1024])
        self.assertEqual(self.row, other)

    def test_v1_empty_and_partial_second_block(self):
        data = self.data.parent / "boundary"
        rows = corpus(data, self.outputs, 41, [0, 65537])
        expected = [hashlib.sha256(b"").hexdigest(),
                    "0a067a60c0dbd93d8456c7dd31ca346a78e99fe7b1d8d89071121f8b98059580"]
        self.assertEqual([row["sha256"] for row in rows], expected)
        for row in rows:
            payload = (data / row["name"]).read_bytes()
            self.assertEqual(len(payload), row["size"])
            self.assertEqual(hashlib.sha256(payload).hexdigest(), row["sha256"])


if __name__ == "__main__":
    unittest.main()
