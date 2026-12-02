"""Tests for the windowed benchmark worker protocol.

Two levels:

* In-process: :func:`app.benchmark.run_cpu_worker` with the affinity
  syscalls mocked — verifies pin self-check, ready reporting, the no-spin
  token wait, abort-before-token, and that only operations fully inside the
  shared monotonic window are counted.
* Subprocess: the real ``python -m app.bench_worker`` child — verifies the
  ready barrier, the shared sampling window, per-CPU first-op deviation,
  the prep-timeout abort, and the gate abort (no GO => no sampling).
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import app.benchmark as bench
from app.benchmark import run_cpu_worker

PROJECT_ROOT = Path(__file__).resolve().parent.parent
READY_PREFIX = "BENCH_READY_JSON "
WINDOW_PREFIX = "BENCH_WINDOW_JSON "
PREP_ERROR_PREFIX = "BENCH_PREP_ERROR_JSON "
RESULT_PREFIX = "BENCH_RESULT_JSON "


def _pipe_pair():
    ctx = mp.get_context("fork")
    return ctx.Pipe(duplex=False)


class WorkerInProcessTests(unittest.TestCase):
    """run_cpu_worker with mocked affinity syscalls (real pipes, real waits)."""

    def _start_worker(self, cpu=7, ready_delay=0.0):
        result_read, result_write = _pipe_pair()
        start_read, start_write = _pipe_pair()
        thread = threading.Thread(
            target=run_cpu_worker,
            args=(cpu, result_write, start_read, (), ready_delay),
            daemon=True,
        )
        return thread, result_read, start_write

    def test_ready_reports_self_verified_mask(self) -> None:
        thread, result_read, start_write = self._start_worker(cpu=7)
        with mock.patch.object(bench.os, "sched_setaffinity", lambda p, c: None), \
             mock.patch.object(bench.os, "sched_getaffinity", lambda p: {7}):
            thread.start()
            ready = result_read.recv()
        self.assertEqual(ready["type"], "ready")
        self.assertEqual(ready["cpu"], 7)
        self.assertEqual(ready["bound_cpus"], [7])
        start_write.close()  # abort: no token
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())

    def test_pin_failure_is_reported_as_ready_error(self) -> None:
        thread, result_read, start_write = self._start_worker(cpu=3)
        with mock.patch.object(
            bench.os, "sched_setaffinity", side_effect=OSError("denied")
        ):
            thread.start()
            ready = result_read.recv()
        self.assertIn("error", ready)
        self.assertIn("绑核失败", ready["error"])
        start_write.close()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())

    def test_pin_readback_mismatch_is_reported(self) -> None:
        thread, result_read, start_write = self._start_worker(cpu=5)
        with mock.patch.object(bench.os, "sched_setaffinity", lambda p, c: None), \
             mock.patch.object(bench.os, "sched_getaffinity", lambda p: {5, 9}):
            thread.start()
            ready = result_read.recv()
        self.assertIn("error", ready)
        self.assertIn("绑核校验不一致", ready["error"])
        start_write.close()
        thread.join(timeout=5)

    def test_no_token_means_no_sampling(self) -> None:
        thread, result_read, start_write = self._start_worker(cpu=1)
        with mock.patch.object(bench.os, "sched_setaffinity", lambda p, c: None), \
             mock.patch.object(bench.os, "sched_getaffinity", lambda p: {1}):
            thread.start()
            ready = result_read.recv()
            self.assertEqual(ready["type"], "ready")
            start_write.close()  # parent went away before GO
            thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        # Only the ready message was sent; the pipe is now at EOF.
        with self.assertRaises(EOFError):
            result_read.recv()

    def test_counts_only_ops_fully_inside_window(self) -> None:
        thread, result_read, start_write = self._start_worker(cpu=2)
        with mock.patch.object(bench.os, "sched_setaffinity", lambda p, c: None), \
             mock.patch.object(bench.os, "sched_getaffinity", lambda p: {2}):
            thread.start()
            ready = result_read.recv()
            self.assertEqual(ready["type"], "ready")
            window_start = time.monotonic() + 0.05
            window_len = 0.3
            start_write.send({"window_start": window_start,
                              "window_end": window_start + window_len})
            start_write.close()
            result = result_read.recv()
            thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result["type"], "result")
        self.assertGreater(result["ops"], 0)
        delay_ms = result["first_op_delay_ms"]
        self.assertIsNotNone(delay_ms)
        # First op starts at/after the window start and well inside the window.
        self.assertGreaterEqual(delay_ms, 0.0)
        self.assertLess(delay_ms, window_len * 1000.0)
        self.assertEqual(result["bound_cpus_end"], [2])


class BenchWorkerSubprocessTests(unittest.TestCase):
    """The real child process: ready barrier, window, abort paths."""

    def _spawn(self, cpus: list[int], duration: float, prep_deadline: float,
               extra_args: list[str] | None = None) -> subprocess.Popen:
        cmd = [
            sys.executable, "-m", "app.bench_worker",
            "--duration", f"{duration:g}",
            "--cpus", ",".join(str(c) for c in cpus),
            "--prep-deadline", f"{prep_deadline:.6f}",
        ] + (extra_args or [])
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(PROJECT_ROOT),
            text=True,
            start_new_session=True,
        )
        # Mimic the scheduler: bind the child to the lease CPUs and verify.
        os.sched_setaffinity(proc.pid, set(cpus))
        self.assertEqual(sorted(os.sched_getaffinity(proc.pid)), sorted(cpus))
        return proc

    @staticmethod
    def _allowed_cpus() -> list[int]:
        return sorted(os.sched_getaffinity(0))

    def test_windowed_run_reports_shared_window_and_counts(self) -> None:
        cpus = self._allowed_cpus()[:2]
        if len(cpus) < 2:
            self.skipTest("need at least 2 CPUs in the affinity mask")
        proc = self._spawn(cpus, duration=0.5,
                           prep_deadline=time.monotonic() + 10)
        try:
            line = proc.stdout.readline()  # type: ignore[union-attr]
            self.assertTrue(line.startswith(READY_PREFIX), line)
            ready = json.loads(line[len(READY_PREFIX):])
            self.assertEqual(ready["ready_cpus"], cpus)
            self.assertGreaterEqual(ready["prep_seconds"], 0.0)
            for item in ready["per_cpu"]:
                self.assertEqual(item["bound_cpus"], [item["cpu"]])

            proc.stdin.write("GO\n")  # type: ignore[union-attr]
            proc.stdin.flush()  # type: ignore[union-attr]
            proc.stdin.close()  # type: ignore[union-attr]

            window = None
            result = None
            for line in proc.stdout:  # type: ignore[union-attr]
                if line.startswith(WINDOW_PREFIX):
                    window = json.loads(line[len(WINDOW_PREFIX):])
                elif line.startswith(RESULT_PREFIX):
                    result = json.loads(line[len(RESULT_PREFIX):])
            rc = proc.wait(timeout=30)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)

        self.assertEqual(rc, 0)
        self.assertIsNotNone(window)
        self.assertIsNotNone(result)
        # One shared monotonic window of exactly the requested length.
        self.assertAlmostEqual(window["seconds"], 0.5, places=6)
        self.assertAlmostEqual(
            window["window_end_monotonic"] - window["window_start_monotonic"],
            0.5, places=3)
        self.assertEqual(result["wall_elapsed_seconds"], window["seconds"])
        per_cpu = {p["cpu"]: p for p in result["per_cpu"]}
        self.assertEqual(sorted(per_cpu), sorted(cpus))
        for cpu in cpus:
            entry = per_cpu[cpu]
            self.assertGreater(entry["operations"], 0)
            self.assertIsNotNone(entry["first_op_delay_ms"])
            self.assertGreaterEqual(entry["first_op_delay_ms"], 0.0)
            self.assertLess(entry["first_op_delay_ms"], 500.0)
        # Group total and ops/s are computed over the window length.
        self.assertEqual(
            result["total_operations"],
            sum(p["operations"] for p in result["per_cpu"]),
        )
        self.assertAlmostEqual(
            result["ops_per_second"],
            result["total_operations"] / window["seconds"],
            delta=0.01,
        )

    def test_prep_timeout_aborts_before_any_sampling(self) -> None:
        cpus = self._allowed_cpus()[:2]
        if len(cpus) < 2:
            self.skipTest("need at least 2 CPUs in the affinity mask")
        proc = self._spawn(
            cpus, duration=5.0,
            prep_deadline=time.monotonic() + 0.8,
            extra_args=["--fake-ready-delay-ms", "3000"],
        )
        try:
            t0 = time.monotonic()
            out, _err = proc.communicate(timeout=30)
            elapsed = time.monotonic() - t0
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        self.assertEqual(proc.returncode, 5)
        self.assertLess(elapsed, 3.0, "prep deadline must abort before the fake delay")
        self.assertIn(PREP_ERROR_PREFIX, out)
        payload = json.loads(
            next(l for l in out.splitlines()
                 if l.startswith(PREP_ERROR_PREFIX))[len(PREP_ERROR_PREFIX):]
        )
        self.assertIn("准备超时", payload["error"])
        self.assertEqual(payload["missing_cpus"], cpus)
        self.assertNotIn(RESULT_PREFIX, out)
        self.assertNotIn(WINDOW_PREFIX, out)

    def test_gate_abort_without_go_never_samples(self) -> None:
        cpus = self._allowed_cpus()[:1]
        proc = self._spawn(cpus, duration=5.0,
                           prep_deadline=time.monotonic() + 10)
        try:
            line = proc.stdout.readline()  # type: ignore[union-attr]
            self.assertTrue(line.startswith(READY_PREFIX), line)
            proc.stdin.close()  # type: ignore[union-attr]  # EOF: cancelled before GO
            rest = proc.stdout.read()  # type: ignore[union-attr]
            rc = proc.wait(timeout=15)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        self.assertEqual(rc, 42)
        self.assertNotIn(RESULT_PREFIX, rest)
        self.assertNotIn(WINDOW_PREFIX, rest)


if __name__ == "__main__":
    unittest.main(verbosity=2)
