"""Built-in CPU benchmark workload (windowed, barrier-synchronised).

Metric definition (stable across the service and the worker subprocess):

* One **operation** (``ops``) is one completed mixed-compute round: a fixed
  block of :data:`INNER_STEPS` 64-bit xorshift mixing steps plus a floating
  point accumulate using a square-root derived value.  The block is
  deliberately compute bound and its result is folded into a checksum so it
  cannot be optimized away.
* All workers of one job share a **single sampling window**
  ``[window_start, window_end)`` on the monotonic clock; the window length is
  exactly the requested run seconds.  A worker counts an operation only when
  the operation **starts and completes inside the window** — the final round
  that straddles ``window_end`` is executed but never counted.
* A job's ``total_operations`` is the sum over all its pinned logical CPUs;
  ``ops_per_second`` is that sum divided by the window length (not by any
  wall time that includes preparation or teardown).

Every worker passes its own affinity read-back verification and reports
``ready`` *before* the group start token is issued; while waiting for the
token and for the window to open, workers sleep in the kernel (blocking pipe
read / ``nanosleep``) and never busy-spin.

Numbers are relative throughput indicators: they depend on CPU model,
frequency, SMT, and any cgroup CPU quota / throttling imposed on the machine.
"""

from __future__ import annotations

import math
import os
import time
from multiprocessing.connection import Connection

MASK64 = (1 << 64) - 1
INNER_STEPS = 128


def mixed_round(state: int, acc: float) -> tuple[int, float]:
    """One benchmark operation: deterministic integer mixing + FP work."""
    x = state & MASK64
    fp_seed = math.sqrt((x & 0xFFFF) + 1.0)
    for _ in range(INNER_STEPS):
        # xorshift64* style mixing with masking to keep 64-bit semantics.
        x ^= (x << 13) & MASK64
        x ^= x >> 7
        x ^= (x << 17) & MASK64
        x &= MASK64
        acc = acc * 0.999999999 + fp_seed * 1e-12 + (x & 0xFF) * 1e-9
    return x, acc


def _sleep_until(deadline_monotonic: float) -> None:
    """Sleep in the kernel until the monotonic deadline (no busy-spinning)."""
    while True:
        remaining = deadline_monotonic - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.5))


def _close_fds(fds: list[int] | tuple[int, ...]) -> None:
    for fd in fds:
        try:
            os.close(fd)
        except OSError:
            pass


def run_cpu_worker(
    cpu: int,
    result_conn: Connection,
    start_conn: Connection,
    fds_to_close: tuple[int, ...] = (),
    ready_delay_seconds: float = 0.0,
) -> None:
    """Pin to ``cpu``, verify, report ready, then sample inside the window.

    Runs in a forked child process.  Protocol with the bench_worker parent:

    1. Close foreign pipe fds inherited from the fork (so EOF semantics and
       teardown stay deterministic), then pin this process to ``cpu`` and
       read the mask back: it must equal exactly ``{cpu}``.
    2. Send ``{"type": "ready", ...}`` (or ``{"error": ...}`` on pin
       failure) over ``result_conn``.
    3. Block on ``start_conn.recv()`` for the group start token — a kernel
       sleep, not a spin.  EOF / no token means the run was aborted before
       the start permission: exit without sampling anything.
    4. Sleep until ``window_start``; count only operations that start and
       complete inside ``[window_start, window_end)``; report the count and
       the deviation of the first operation from the window start.
    """
    _close_fds(fds_to_close)

    # --- pin + self verification of the affinity mask ---
    try:
        os.sched_setaffinity(0, {cpu})
        bound = sorted(os.sched_getaffinity(0))
        if bound != [cpu]:
            raise RuntimeError(f"绑核校验不一致: 期望 [{cpu}]，实际 {bound}")
    except (OSError, RuntimeError) as exc:
        try:
            result_conn.send({"type": "ready", "cpu": cpu,
                              "error": f"绑核失败: {exc}"})
        except (BrokenPipeError, OSError):
            pass
        finally:
            result_conn.close()
            start_conn.close()
        return

    if ready_delay_seconds > 0:
        # Self-test hook (BENCH_WORKER_FAKE_READY_DELAY_MS, passed through as
        # --fake-ready-delay-ms): simulate a slow pin/ready path so the
        # scheduler's prep-timeout handling can be exercised deterministically.
        time.sleep(ready_delay_seconds)

    try:
        result_conn.send(
            {
                "type": "ready",
                "cpu": cpu,
                "bound_cpus": bound,
                "ready_monotonic": time.monotonic(),
            }
        )
    except (BrokenPipeError, OSError):
        result_conn.close()
        start_conn.close()
        return

    # --- wait for the group start token (blocking => no busy-spin) ---
    try:
        token = start_conn.recv()
    except (EOFError, OSError):
        # Aborted before the start permission (cancel / prep failure / parent
        # gone): this worker must never sample.
        return
    finally:
        start_conn.close()
    if not isinstance(token, dict) or "window_start" not in token:
        return
    window_start = float(token["window_start"])
    window_end = float(token["window_end"])

    # --- align to the shared window, then sample ---
    _sleep_until(window_start)

    state = (0x9E3779B97F4A7C15 ^ (cpu * 0xBF58476D1CE4E5B9)) & MASK64
    acc = 0.0
    ops = 0
    first_op_start: float | None = None
    while True:
        op_start = time.monotonic()
        if op_start >= window_end:
            break
        state, acc = mixed_round(state, acc)
        op_end = time.monotonic()
        if op_end > window_end:
            break  # straddles the window edge: started inside, finished outside
        if first_op_start is None:
            first_op_start = op_start
        ops += 1

    try:
        bound_end = sorted(os.sched_getaffinity(0))
    except OSError:  # pragma: no cover - defensive
        bound_end = []
    try:
        result_conn.send(
            {
                "type": "result",
                "cpu": cpu,
                "ops": ops,
                "first_op_delay_ms": (
                    None
                    if first_op_start is None
                    else round((first_op_start - window_start) * 1000.0, 3)
                ),
                "bound_cpus_end": bound_end,
                "checksum": (state & MASK64, round(acc, 12)),
            }
        )
    except (BrokenPipeError, OSError):
        pass
    finally:
        result_conn.close()
