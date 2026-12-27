#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: trace.sh <trace_id> [--since 2h]

Follow one webhook through the platform: container logs, the log index, and the
receipt, DLQ and ledger audit rows that share the trace id.
USAGE
}

(($#)) || { usage >&2; exit 2; }
case "$1" in -h | --help) usage; exit 0 ;; esac
trace_id="$1"
since=2h
[[ "${2:-}" == "--since" ]] && since="$3"
[[ "$trace_id" =~ ^[0-9a-f]{32}$ ]] || die "trace_id must be 32 hex characters"
need docker jq curl

echo "== container logs (last $since)"
service_logs "$since" "${PIPELINE_SERVICES[@]}" |
    grep -F "$trace_id" |
    jq -s -r 'sort_by(.ts)[]
        | [.ts, .service, .level, .event, (.error_code // .http_status // "-" | tostring), (.message // "")]
        | @tsv' || echo "(none)"

echo
echo "== log index"
es_search "$(jq -n --arg id "$trace_id" \
    '{size: 50, sort: [{"@timestamp": "asc"}], query: {term: {trace_id: $id}}}')" |
    jq -r '.hits.hits[]._source
        | [.ts, .service, .level, .event, (.device_serial // "-"), (.event_type // "-")]
        | @tsv'

echo
echo "== receipt"
psql_ro -c "SELECT kafka_partition, kafka_offset, partner_id, factory_site_id, line_id,
                   device_serial, event_type, received_at, archive_object
              FROM ingest.webhook_receipt WHERE trace_id = '$trace_id'"

echo "== dead letter"
psql_ro -c "SELECT error_code, error_detail, failed_at, replayed_at, quarantine_object
              FROM ingest.dlq_event WHERE trace_id = '$trace_id'"

echo "== ledger"
psql_ro -c "SELECT a.event_type, a.outcome, a.replay_count, a.recorded_at, d.status AS device_status
              FROM ledger.provisioning_audit a
              LEFT JOIN ledger.device_provisioning d USING (device_serial)
             WHERE a.trace_id = '$trace_id'"
