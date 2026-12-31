import argparse
import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import sys
import unittest

from series import summarize, read_reports
from scenarios import add_options, prepare, resolve


class ScenarioTest(unittest.TestCase):
    def options(self, *argv):
        parser = argparse.ArgumentParser()
        add_options(parser)
        return resolve(parser, parser.parse_args(argv))

    def test_series_separates_failures_and_retries(self):
        sample = dict(variant="B", run="b", binary_sha256="one", ok=True, elapsed_ns=100)
        all_rows = [sample, dict(sample, run="b2", interrupted=True, elapsed_ns=999),
                    dict(sample, run="b3", ok=False)]
        b = summarize(all_rows)["B"]
        self.assertEqual((b["trials"], b["passed"], b["clean"], b["median_ns"]), (3, 2, 1, 100))
        with self.assertRaises(ValueError):
            summarize([sample, sample])
        with self.assertRaises(ValueError):
            summarize([sample, dict(sample, run="c", variant="C", binary_sha256="two")])

    @unittest.skipUnless(sys.platform == "linux", "the runner uses Linux procfs")
    def test_process_usage(self):
        import os
        from types import SimpleNamespace
        from run import process_usage, resource_delta
        proc = SimpleNamespace(pid=os.getpid())
        usage = resource_delta(process_usage(proc), proc)
        self.assertGreater(usage["ticks_per_second"], 0)
        self.assertGreater(usage["peak_rss_kib"], 0)
        self.assertGreaterEqual(usage["cpu_ticks"], 0)

    def test_summary_keys_can_change_order(self):
        rows = list(read_reports(["path", '{"archive_local":true,"binary_sha256":"a"}',
                                  '{"binary_sha256":"b","build":"release"}']))
        self.assertEqual([r["binary_sha256"] for r in rows], ["a", "b"])

    def test_paired_report_uses_only_saved_evidence(self):
        runner = Path(__file__).resolve().parent
        data = runner.parent / "evidence" / "review-many.jsonl"
        # Exclude third-party packages, including the Kafka SDK.
        cmd = [sys.executable, "-B", "-S", str(runner / "paired.py"), "--report", str(data)]
        groups = json.loads(subprocess.check_output(cmd))
        self.assertEqual(sum(r["runs"] for r in groups), len(data.read_text().splitlines()))
        self.assertEqual({r["variant"] for r in groups}, {"A", "B"})
        result = subprocess.run(cmd + ["--load"], capture_output=True)
        self.assertEqual(result.returncode, 2)

    def test_load_opt_in(self):
        for name, count, size in (("small-1k", 1000, 10240), ("small", 10000, 10240),
                                  ("half", 500, 1048576), ("many", 1000, 1048576),
                                  ("large", 3, 1073741824)):
            with self.subTest(name=name):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ex:
                    self.options("--scenario", name)
                self.assertEqual(ex.exception.code, 2)
                args = self.options("--scenario", name, "--load")
                self.assertEqual((args.phase, args.count, args.size), ("load", count, size))

    def test_copy_is_independent_and_cache_is_verified(self):
        args = self.options()
        self.assertEqual((args.phase, args.count, args.size), ("smoke", 10, 1048576))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args.cache = root / "cache"
            first = prepare(root / "a", ["archive"], args)
            name = first[0]["name"]
            (root / "a" / name).write_bytes(b"changed")
            self.assertEqual(first, prepare(root / "b", ["archive"], args))
            next(args.cache.glob("*/" + name)).write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "damaged input"):
                prepare(root / "c", ["archive"], args)


if __name__ == "__main__":
    unittest.main()
