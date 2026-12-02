"""Benchmark entry point launched as a child of the FastAPI service.

Protocol with the scheduler (parent):

1. Parent spawns ``python -m app.bench_worker --duration D --cpus a,b,c
   --prep-deadline T --lead-ms L`` with ``stdin=PIPE`` / ``stdout=PIPE`` and
   its own process group.
2. Parent binds this process to exactly ``--cpus`` via
   ``os.sched_setaffinity(pid, ...)`` and verifies the mask *before* anything
   else happens; this process re-checks its own mask at startup.
3. This process forks one pinned worker per logical CPU **before** any run
   permission: every worker pins itself, verifies its own affinity mask and
   reports ``ready``; workers then block on a pipe waiting for the group
   start token (kernel sleep — no busy-spinning).
4. When **all** workers are ready before ``--prep-deadline`` (a
   ``time.monotonic()`` timestamp shared with the parent), this process
   prints ``BENCH_READY_JSON {...}`` and blocks on the stdin gate.  If the
   deadline passes or any worker fails to pin, it prints
   ``BENCH_PREP_ERROR_JSON {...}``, terminates the workers and exits
   non-zero — nothing is ever sampled.
5. Parent writes ``GO\\n`` (the run permission) only after a final
   cancellation check.  On ``GO`` this process computes one shared sampling
   window ``[now+lead, now+lead+duration)`` on the monotonic clock, prints
   ``BENCH_WINDOW_JSON {...}`` and broadcasts the window to every worker.
6. Each worker counts only operations that start **and** complete inside the
   window and reports its count plus the deviation of its first operation
   from the window start.  This process collects the whole group's results
   and prints exactly one ``BENCH_RESULT_JSON {...}`` line;
   ``ops_per_second`` is the group total divided by the window length.

If stdin reaches EOF / a non-GO line before the gate, or the parent goes
away, the workers are terminated without sampling (exit
``GATE_ABORT_EXIT``).  Any diagnostics go to stderr.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sys
import time
from datetime import datetime, timezone
from multiprocessing.connection import wait as wait_for_connections
from typing import Any

from .benchmark import run_cpu_worker

RESULT_PREFIX = "BENCH_RESULT_JSON "
READY_PREFIX = "BENCH_READY_JSON "
WINDOW_PREFIX = "BENCH_WINDOW_JSON "
PREP_ERROR_PREFIX = "BENCH_PREP_ERROR_JSON "
GATE_LINE = "GO"
GATE_ABORT_EXIT = 42
PREP_FAIL_EXIT = 5
BENCHMARK_ID = "cpu-mixed-xorshift-fp-v2-windowed"


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Built-in CPU benchmark worker")
    parser.add_argument("--duration", type=float, required=True,
                        help="Sampling window length in seconds (monotonic clock)")
    parser.add_argument("--cpus", type=str, required=True,
                        help="Comma-separated logical CPU ids to use")
    parser.add_argument("--prep-deadline", type=float, default=0.0,
                        help="Absolute time.monotonic() deadline by which all "
                             "per-CPU workers must be pinned and ready "
                             "(0 disables the check)")
    parser.add_argument("--lead-ms", type=int, default=50,
                        help="Lead time between GO and the window start, so "
                             "every worker can receive the token and sleep "
                             "until the shared window opens")
    parser.add_argument("--fake-ready-delay-ms", type=int, default=0,
                        help="Self-test hook: each worker sleeps this long "
                             "before reporting ready")
    return parser.parse_args(argv)


def _iso(wall_ts: float) -> str:
    return datetime.fromtimestamp(wall_ts, timezone.utc).isoformat(timespec="milliseconds")


def _shutdown_workers(procs: list[mp.Process], grace: float = 2.0) -> None:
    """Terminate -> join -> kill every per-CPU worker, then reap them."""
    for proc in procs:
        if proc.is_alive():
            proc.terminate()
    deadline = time.monotonic() + grace
    for proc in procs:
        proc.join(timeout=max(0.05, deadline - time.monotonic()))
    for proc in procs:
        if proc.is_alive():
            proc.kill()
    for proc in procs:
        proc.join(timeout=2.0)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        cpus = sorted({int(part) for part in args.cpus.split(",") if part.strip()})
    except ValueError:
        print(f"bench_worker: invalid --cpus {args.cpus!r}", file=sys.stderr)
        return 2
    if not cpus or args.duration <= 0:
        print("bench_worker: need non-empty --cpus and positive --duration",
              file=sys.stderr)
        return 2

    duration = float(args.duration)
    prep_deadline = float(args.prep_deadline or 0.0)
    lead_seconds = max(0.0, args.lead_ms / 1000.0)
    ready_delay_seconds = max(0.0, args.fake_ready_delay_ms / 1000.0)

    # Confirm the mask the scheduler set on us before forking anything.  The
    # scheduler already verified it via sched_getaffinity(pid); here we fail
    # fast if something narrowed or changed it.
    try:
        own_mask = sorted(os.sched_getaffinity(0))
    except OSError as exc:
        print(f"bench_worker: cannot read own affinity: {exc}", file=sys.stderr)
        return 3
    if set(own_mask) != set(cpus):
        print(
            f"bench_worker: affinity mismatch before run: expected {cpus}, "
            f"actual {own_mask}",
            file=sys.stderr,
        )
        return 3

    ctx = mp.get_context("fork")
    procs: list[mp.Process] = []
    result_conns: dict[int, Any] = {}   # cpu -> read end (worker -> here)
    start_conns: dict[int, Any] = {}    # cpu -> write end (here -> worker)
    open_fds: list[int] = []            # pipe fds held by this parent process
    ready: dict[int, dict[str, Any]] = {}
    fork_begin = time.monotonic()

    def prep_fail(reason: str) -> int:
        """Abort during preparation: report, tear down every worker, exit."""
        prep_seconds = time.monotonic() - fork_begin
        payload = {
            "error": reason,
            "prep_seconds": round(prep_seconds, 6),
            "prep_deadline_monotonic": prep_deadline or None,
            "ready_cpus": sorted(ready),
            "missing_cpus": [c for c in cpus if c not in ready],
        }
        print(PREP_ERROR_PREFIX + json.dumps(payload, ensure_ascii=False), flush=True)
        print(f"bench_worker: {reason}", file=sys.stderr, flush=True)
        _shutdown_workers(procs)
        return PREP_FAIL_EXIT

    # --- fork one pinned worker per logical CPU (before any run permission) ---
    if prep_deadline and prep_deadline - time.monotonic() <= 0:
        return prep_fail(
            f"准备超时：领核后 {prep_deadline:.3f} 的准备时限在子进程启动前已耗尽"
        )
    for cpu in cpus:
        result_read, result_write = ctx.Pipe(duplex=False)
        start_read, start_write = ctx.Pipe(duplex=False)
        # Fds this worker must close after fork: the parent-held ends of all
        # *earlier* workers' pipes.  (Only parent-kept ends are tracked in
        # open_fds; closed fd numbers must never be listed, because the next
        # os.pipe() would reuse them and the worker would close its own ends.)
        fds_snapshot = tuple(open_fds)
        proc = ctx.Process(
            target=run_cpu_worker,
            args=(cpu, result_write, start_read, fds_snapshot, ready_delay_seconds),
            name=f"bench-cpu-{cpu}",
            daemon=False,
        )
        try:
            proc.start()
        except Exception as exc:  # noqa: BLE001 - fork failures must abort prep
            result_read.close()
            result_write.close()
            start_read.close()
            start_write.close()
            return prep_fail(f"为逻辑CPU {cpu} fork worker 失败: {exc!r}")
        # The worker owns result_write / start_read now.
        result_write.close()
        start_read.close()
        open_fds.extend([result_read.fileno(), start_write.fileno()])
        procs.append(proc)
        result_conns[cpu] = result_read
        start_conns[cpu] = start_write

    # --- wait until every worker reports ready (bounded by the prep deadline) ---
    conn_to_cpu = {conn: cpu for cpu, conn in result_conns.items()}
    pending: list[Any] = list(result_conns.values())
    while len(ready) < len(cpus):
        if prep_deadline:
            remaining = prep_deadline - time.monotonic()
            if remaining <= 0:
                missing = [c for c in cpus if c not in ready]
                return prep_fail(
                    f"准备超时：领核后 {prep_deadline:.3f} 的时限到期，"
                    f"逻辑CPU {missing} 的 worker 未就绪（已就绪 {sorted(ready)}）"
                )
            wait_timeout: float | None = remaining
        else:
            wait_timeout = None
        try:
            readable = wait_for_connections(pending, timeout=wait_timeout)
        except (OSError, ValueError) as exc:
            return prep_fail(f"等待 worker 就绪时出错: {exc!r}")
        if not readable:
            missing = [c for c in cpus if c not in ready]
            return prep_fail(
                f"准备超时：{prep_deadline:.3f} 的时限到期，"
                f"逻辑CPU {missing} 的 worker 未就绪（已就绪 {sorted(ready)}）"
            )
        for conn in readable:
            cpu = conn_to_cpu[conn]
            pending.remove(conn)
            try:
                msg = conn.recv()
            except (EOFError, OSError):
                return prep_fail(f"逻辑CPU {cpu} 的 worker 在就绪前异常退出")
            if not isinstance(msg, dict) or msg.get("error"):
                detail = msg.get("error") if isinstance(msg, dict) else repr(msg)
                return prep_fail(f"逻辑CPU {cpu} 绑核校验失败: {detail}")
            ready[cpu] = msg

    prep_seconds = time.monotonic() - fork_begin
    ready_payload = {
        "prep_seconds": round(prep_seconds, 6),
        "prep_deadline_monotonic": prep_deadline or None,
        "ready_cpus": cpus,
        "per_cpu": [
            {
                "cpu": cpu,
                "ready_offset_seconds": round(
                    float(ready[cpu].get("ready_monotonic", fork_begin)) - fork_begin, 6
                ),
                "bound_cpus": ready[cpu].get("bound_cpus", []),
            }
            for cpu in cpus
        ],
    }
    print(READY_PREFIX + json.dumps(ready_payload, ensure_ascii=False), flush=True)

    # --- start gate: no sampling until the scheduler says GO ---
    try:
        gate = sys.stdin.readline()
    except Exception as exc:  # pragma: no cover - defensive
        print(f"bench_worker: gate read failed: {exc!r}", file=sys.stderr)
        _shutdown_workers(procs)
        return GATE_ABORT_EXIT
    if not gate or gate.strip() != GATE_LINE:
        print("bench_worker: start gate not opened (cancelled before dispatch)",
              file=sys.stderr)
        _shutdown_workers(procs)
        return GATE_ABORT_EXIT

    # --- open the shared sampling window and broadcast it to the group ---
    now_mono = time.monotonic()
    now_wall = time.time()
    window_start = now_mono + lead_seconds
    window_end = window_start + duration
    window_payload = {
        "window_start_monotonic": round(window_start, 6),
        "window_end_monotonic": round(window_end, 6),
        "seconds": duration,
        "start_at": _iso(now_wall + (window_start - now_mono)),
        "end_at": _iso(now_wall + (window_end - now_mono)),
    }
    print(WINDOW_PREFIX + json.dumps(window_payload, ensure_ascii=False), flush=True)
    token = {"window_start": window_start, "window_end": window_end}
    for cpu, conn in start_conns.items():
        try:
            conn.send(token)
        except (BrokenPipeError, OSError):
            pass
        finally:
            conn.close()

    # --- collect every worker's in-window result ---
    results: dict[int, dict[str, Any]] = {}
    errors: list[str] = []
    pending = list(result_conns.values())
    collect_deadline = window_end + max(30.0, duration + 30.0)
    while pending:
        remaining = collect_deadline - time.monotonic()
        if remaining <= 0:
            missing = [conn_to_cpu[c] for c in pending]
            errors.append(f"等待结果超时，逻辑CPU {missing} 未返回")
            break
        try:
            readable = wait_for_connections(pending, timeout=remaining)
        except (OSError, ValueError) as exc:  # pragma: no cover - defensive
            errors.append(f"等待结果出错: {exc!r}")
            break
        if not readable:
            missing = [conn_to_cpu[c] for c in pending]
            errors.append(f"等待结果超时，逻辑CPU {missing} 未返回")
            break
        for conn in readable:
            cpu = conn_to_cpu[conn]
            pending.remove(conn)
            try:
                msg = conn.recv()
            except (EOFError, OSError):
                msg = None
            finally:
                conn.close()
            if msg is None:
                errors.append(f"逻辑CPU {cpu} 的 worker 未返回结果")
            elif not isinstance(msg, dict) or msg.get("error"):
                detail = msg.get("error") if isinstance(msg, dict) else repr(msg)
                errors.append(f"逻辑CPU {cpu}: {detail}")
            else:
                results[cpu] = msg

    # Reap every per-CPU child.  The timeout is generous relative to duration.
    join_timeout = max(30.0, duration + 30.0)
    for proc in procs:
        proc.join(timeout=join_timeout)
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=5.0)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=5.0)

    # Post-run pin sanity: warn if a worker's mask drifted during sampling.
    for cpu, msg in results.items():
        end_mask = msg.get("bound_cpus_end") or []
        if end_mask and end_mask != [cpu]:
            errors.append(f"逻辑CPU {cpu} 采样结束时掩码变为 {end_mask}")

    window_seconds = window_end - window_start
    total_ops = sum(int(msg["ops"]) for msg in results.values())
    result = {
        "benchmark": BENCHMARK_ID,
        "duration_requested_seconds": duration,
        "wall_elapsed_seconds": round(window_seconds, 6),
        "window": window_payload,
        "prep": ready_payload,
        "logical_cpus": cpus,
        "cpu_count_used": len(results),
        "total_operations": total_ops,
        "ops_per_second": round(total_ops / window_seconds, 3) if window_seconds > 0 else 0.0,
        "per_cpu": [
            {
                "cpu": cpu,
                "operations": int(results[cpu]["ops"]),
                "first_op_delay_ms": results[cpu].get("first_op_delay_ms"),
                "bound_cpus": ready[cpu].get("bound_cpus", []),
                "checksum": results[cpu].get("checksum"),
            }
            for cpu in sorted(results)
        ],
        "warnings": errors,
    }
    print(RESULT_PREFIX + json.dumps(result, ensure_ascii=False), flush=True)
    if errors and not results:
        print("bench_worker: all CPU workers failed: " + "; ".join(errors),
              file=sys.stderr, flush=True)
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
