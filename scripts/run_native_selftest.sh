#!/usr/bin/env bash
# Native (non-Docker) verification path for environments without Docker.
# Creates .venv if needed, runs topology/scheduler/benchmark unit tests, then
# starts several uvicorn instances with different configs and runs the e2e
# self-test against each:
#   8010  JOB_STARTUP_GATE_DELAY_MS=250  -> full suite, deterministic
#                                          cancel-after-ready / pre-GO race
#   8013  BENCH_WORKER_FAKE_READY_DELAY_MS=400 -> full suite + slow-ready
#                                          visibility + cancel-during-prep
#   8014  BENCH_WORKER_FAKE_READY_DELAY_MS=5000 + BENCH_PREP_TIMEOUT_SECONDS=1
#                                       -> prep-timeout scenario only
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ ! -x .venv/bin/python ]]; then
  python3 -m venv --without-pip .venv
  mkdir -p /tmp/getpip-dl
  if [[ ! -s /tmp/getpip-dl/get-pip.py ]]; then
    curl -fsSL https://bootstrap.pypa.io/get-pip.py -o /tmp/getpip-dl/get-pip.py
  fi
  .venv/bin/python -I /tmp/getpip-dl/get-pip.py -q
fi
.venv/bin/python -m pip install -q -r requirements.txt

echo "== unit tests =="
.venv/bin/python -m unittest discover -s tests -v

SRV_PIDS=()
cleanup() {
  for pid in "${SRV_PIDS[@]:-}"; do
    kill "${pid}" 2>/dev/null || true
  done
  for pid in "${SRV_PIDS[@]:-}"; do
    wait "${pid}" 2>/dev/null || true
  done
}
trap cleanup EXIT

start_server() {  # port logfile [env assignments...]
  local port="$1" logfile="$2"; shift 2
  env "$@" .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port "${port}" \
    > "${logfile}" 2>&1 &
  SRV_PIDS+=($!)
  for _ in $(seq 1 60); do
    if .venv/bin/python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:${port}/health',timeout=2)" 2>/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  echo "server on ${port} failed to start" >&2
  return 1
}

echo "== [1/3] full e2e on :8010 (JOB_STARTUP_GATE_DELAY_MS=250) =="
start_server 8010 /tmp/cpu-sched-8010.log JOB_STARTUP_GATE_DELAY_MS=250
.venv/bin/python scripts/selftest.py --base-url http://127.0.0.1:8010 \
  --cancel-iterations 3 --report /tmp/cpu-sched-selftest-8010.json

echo "== [2/3] full e2e + slow-ready on :8013 (fake ready delay 400ms) =="
start_server 8013 /tmp/cpu-sched-8013.log BENCH_WORKER_FAKE_READY_DELAY_MS=400
.venv/bin/python scripts/selftest.py --base-url http://127.0.0.1:8013 \
  --cancel-iterations 1 --slow-ready-ms 400 \
  --report /tmp/cpu-sched-selftest-8013.json

echo "== [3/3] prep-timeout scenario on :8014 (delay 5000ms > timeout 1s) =="
start_server 8014 /tmp/cpu-sched-8014.log \
  BENCH_WORKER_FAKE_READY_DELAY_MS=5000 BENCH_PREP_TIMEOUT_SECONDS=1
.venv/bin/python scripts/selftest.py --base-url http://127.0.0.1:8014 \
  --prep-timeout-check --report /tmp/cpu-sched-selftest-8014.json

echo "ALL NATIVE SELF-TESTS PASSED"
