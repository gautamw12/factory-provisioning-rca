#!/usr/bin/env bash

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE=(docker compose --project-directory "$ROOT")
ES_URL="${ES_URL:-http://localhost:9200}"
FAULT_URL="${FAULT_URL:-http://localhost:8090}"
LOG_INDEX="provisioning-logs-*"
PIPELINE_SERVICES=(gateway validator ledger-writer archiver monitor)

die() {
    echo "error: $*" >&2
    exit 1
}

need() {
    local cmd
    for cmd in "$@"; do
        command -v "$cmd" >/dev/null 2>&1 || die "$cmd is not installed"
    done
}

service_logs() {
    local since="$1"
    shift
    "${COMPOSE[@]}" logs --no-color --no-log-prefix --since "$since" "$@" 2>/dev/null
}

psql_ro() {
    "${COMPOSE[@]}" exec -T postgres psql -U triage_ro -d provisioning -X -q -P pager=off "$@"
}

rpk() {
    "${COMPOSE[@]}" exec -T redpanda rpk "$@"
}

kcat_run() {
    if command -v kcat >/dev/null 2>&1; then
        kcat -b "${KAFKA_BROKERS:-localhost:19092}" "$@"
    else
        "${COMPOSE[@]}" --progress quiet run --rm -T kcat -b redpanda:9092 "$@"
    fi
}

es_search() {
    curl -fsS -H 'Content-Type: application/json' \
        "$ES_URL/$LOG_INDEX/_search?ignore_unavailable=true" -d "$1"
}

table() {
    if command -v column >/dev/null 2>&1; then
        column -t -s $'\t'
    else
        cat
    fi
}
