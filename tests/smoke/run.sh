#!/usr/bin/env bash
# Start the smoke test stack, run the tests against it, and tear it down again.
#
#   tests/smoke/run.sh                  # build, up, test, down
#   KEEP_STACK=1 tests/smoke/run.sh     # leave the stack running afterwards
#   NO_UP=1 tests/smoke/run.sh          # test an already running stack
#   MANAGER_IMAGE=my-manager tests/smoke/run.sh   # test with a local manager build
#   tests/smoke/run.sh -k history       # extra args go to pytest
#
# Needs Docker; the tests need pytest and requests (installed into a venv if you are
# not in one).  Only 127.0.0.1:${SMOKE_GRAFANA_PORT:-24000} is published.
set -euo pipefail

cd "$(dirname "$0")"

export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-metricq-grafana-smoke}"
LOG_DIR="${LOG_DIR:-smoke-logs}"
compose=(docker compose -f docker-compose.yml)

if [ -z "${VIRTUAL_ENV:-}" ]; then
    if [ ! -x .venv/bin/pytest ]; then
        python3 -m venv .venv
        .venv/bin/pip install --quiet -r requirements.txt
    fi
    PATH="$PWD/.venv/bin:$PATH"
fi

dump_logs() {
    mkdir -p "$LOG_DIR"
    "${compose[@]}" ps -a >"$LOG_DIR/ps.txt" 2>&1 || true
    "${compose[@]}" logs --no-color --timestamps >"$LOG_DIR/compose.log" 2>&1 || true
    echo "logs written to $LOG_DIR/ (compose.log, ps.txt)" >&2
}

cleanup() {
    if [ "${KEEP_STACK:-0}" = "1" ]; then
        echo "KEEP_STACK=1: stack left running as project '$COMPOSE_PROJECT_NAME'" >&2
    else
        "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

if [ "${NO_UP:-0}" != "1" ]; then
    # `up` alone keeps using whatever :edge image is in the local cache, which may be
    # months old and then tests something nobody runs anymore.  So pull explicitly and
    # fail if that does not work (if it fails with `denied` for a public ghcr.io/metricq
    # image, your `docker login ghcr.io` has expired: `docker logout ghcr.io`).
    # Images overridden by the caller (MANAGER_IMAGE, DB_HTA_IMAGE) are local builds.
    pull=(rabbitmq-server couchdb-server couchdb-setup)
    [ -n "${MANAGER_IMAGE:-}" ] || pull+=(metricq-manager)
    [ -n "${DB_HTA_IMAGE:-}" ] || pull+=(db-hta-smoke)
    "${compose[@]}" pull --quiet "${pull[@]}"
    "${compose[@]}" up --detach --build
fi

status=0
pytest -v "$@" || status=$?

if [ "$status" -ne 0 ]; then
    dump_logs
fi
exit "$status"
