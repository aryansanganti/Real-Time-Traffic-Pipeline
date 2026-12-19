#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

project="realtime-traffic-smoke-$(date +%s)-$$"
export KAFKA_PORT="${SMOKE_KAFKA_PORT:-29093}"

compose() {
    docker compose -p "$project" "$@"
}

cleanup() {
    code=$?
    trap - EXIT
    if [ "$code" -ne 0 ]; then
        compose logs --tail=70 kafka-init pipeline >&2 || true
    fi
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Build under the main project name and reuse those same images for the smoke project.
docker compose --progress plain build producer pipeline dashboard
compose up -d kafka kafka-init
compose wait kafka-init
epoch="$(date -u +%Y-%m-%dT%H:%M:00Z)"
compose run --rm -T --no-deps producer python -m traffic.smoke_fixture initial "$epoch"
compose up -d pipeline
compose run --rm -T --no-deps dashboard python -m dashboard.smoke_check initial
compose restart pipeline
compose run --rm -T --no-deps producer python -m traffic.smoke_fixture restart "$epoch"
compose run --rm -T --no-deps dashboard python -m dashboard.smoke_check restart
