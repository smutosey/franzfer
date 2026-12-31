"""Reproduce the Rust main-thread Memcheck stack with two offline containers."""
import argparse
import hashlib
import re
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
COMMON = ["docker", "run", "--rm", "--pull=never", "--network=none"]
BUILDER = "franzfer-dev:local"
CHECKER = "franzfer:memcheck"


def run():
    images = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", BUILDER, CHECKER],
        text=True,
    ).splitlines()
    with tempfile.TemporaryDirectory(prefix="thread-", dir=HERE) as tmp:
        version = subprocess.check_output([
            *COMMON, "-v", f"{HERE / 'thread.rs'}:/thread.rs:ro", "-v", f"{tmp}:/out",
            images[0], "sh", "-ec",
            "rustc -Vv && rustc --edition 2024 -O /thread.rs -o /out/thread",
        ], text=True)
        digest = hashlib.sha256((Path(tmp) / "thread").read_bytes()).hexdigest()
        report = subprocess.check_output([
            *COMMON, "-v", f"{tmp}:/probe:ro", "--entrypoint", "/usr/bin/valgrind",
            images[1], "--tool=memcheck", "--trace-children=yes", "--track-origins=yes",
            "--leak-check=full", "--show-leak-kinds=definite,indirect,possible",
            "--errors-for-leak-kinds=definite,indirect", "--error-exitcode=53",
            "/probe/thread", "all",
        ], stderr=subprocess.STDOUT, text=True)
    evidence = f"{BUILDER} {images[0]}\n{CHECKER} {images[1]}\n{version}binary sha256:{digest}\n{report}"
    return evidence


def verify(report):
    assert "Using Valgrind-3.19.0" in report
    for mode in ("empty", "current", "ready", "wait", "repeat"):
        pid, = re.findall(rf"==(\d+)== Command: /probe/thread {mode}$", report, re.M)
        lines = "\n".join(line for line in report.splitlines() if line.startswith(f"=={pid}=="))
        assert "ERROR SUMMARY: 0 errors" in lines
        assert "definitely lost: 0 bytes" in lines and "indirectly lost: 0 bytes" in lines
        size, blocks = re.search(r"possibly lost: ([0-9,]+) bytes in ([0-9,]+) blocks", lines).groups()
        print(f"{mode}: possibly lost {size} bytes in {blocks} blocks")
        # Verify the observed signature of this toolchain, not a universal allowance.
        if mode in ("empty", "ready"):
            assert (size, blocks) == ("0", "0")
        else:
            assert (size, blocks) == ("64", "1")
            assert "std::thread::current::init_current" in lines
            if mode != "current":
                assert "std::sync::mpmc::context::Context>::new" in lines
                assert "std::sync::mpmc::array::Channel<i32>>::recv" in lines


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify saved report without Docker")
    args = parser.parse_args()
    path = HERE / "thread.memcheck"
    if not args.check:
        path.write_text(run(), encoding="utf-8", newline="\n")
    verify(path.read_text(encoding="utf-8"))
