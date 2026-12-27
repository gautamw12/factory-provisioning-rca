#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: es-search.sh '<lucene query>' [--since 15m] [-n 20] [--json]

Search the service log index with curl.

  cli/es-search.sh 'http_status:401 AND factory_site_id:ORK1'
  cli/es-search.sh '"firmware_hash"' --since 1h -n 5
  cli/es-search.sh 'event:duplicate_rejected AND partner_id:us-lonestar' --json
USAGE
}

(($#)) || { usage >&2; exit 2; }
query=""
since=15m
size=20
json=0
while (($#)); do
    case "$1" in
        --since) since="$2"; shift ;;
        -n) size="$2"; shift ;;
        --json) json=1 ;;
        -h | --help) usage; exit 0 ;;
        *) query="$1" ;;
    esac
    shift
done
[[ -n "$query" ]] || die "a query is required"
need curl jq

body="$(jq -n --arg q "$query" --arg since "now-$since" --argjson size "$size" '{
    size: $size,
    track_total_hits: true,
    sort: [{"@timestamp": "desc"}],
    query: {bool: {
        must: [{query_string: {query: $q, default_operator: "AND", lenient: true}}],
        filter: [{range: {"@timestamp": {gte: $since}}}]
    }}
}')"

result="$(es_search "$body")" || die "search failed, check the query syntax"

if ((json)); then
    jq '.hits.hits[]._source | del(."@timestamp")' <<<"$result"
    exit 0
fi

echo "$(jq '.hits.total.value' <<<"$result") matching log lines, newest $size:"
jq -r '.hits.hits[]._source
    | [ .ts, .service, .level, .event,
        (.error_code // .http_status // "-" | tostring),
        (.partner_id // "-"), (.trace_id // "-"), (.message // "" | .[0:100]) ]
    | @tsv' <<<"$result"
