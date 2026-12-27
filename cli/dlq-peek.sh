#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: dlq-peek.sh [-n 20] [--partner ID] [--raw]

Read the newest messages on device.provisioning.dlq with kcat (no consumer group, no
commits) and print the error headers next to the rejected payload.

  -n COUNT        messages to show (default 20)
  --partner ID    only messages from this partner_id
  --raw           print full JSON per message instead of the table
USAGE
}

count=20
partner=""
raw=0
while (($#)); do
    case "$1" in
        -n) count="$2"; shift ;;
        --partner) partner="$2"; shift ;;
        --raw) raw=1 ;;
        -h | --help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
    shift
done
need jq

messages="$(
    kcat_run -C -t device.provisioning.dlq -o "-$count" -e -q -J |
        jq -c --arg partner "$partner" '
            (.headers as $h
             | reduce range(0; ($h | length); 2) as $i ({}; .[$h[$i]] = $h[$i + 1])) as $headers
            | select($partner == "" or $headers.partner_id == $partner)
            | {partition, offset, headers: $headers, payload: (.payload | fromjson? // .)}' |
        jq -s -c --argjson count "$count" 'sort_by(.headers.failed_at) | .[-$count:][]'
)"

if [[ -z "$messages" ]]; then
    echo "no messages on the DLQ"
    exit 0
fi

if ((raw)); then
    jq . <<<"$messages"
    exit 0
fi

{
    printf 'FAILED_AT\tPARTNER\tP/OFFSET\tEVENT_TYPE\tSERIAL\tERROR\tDETAIL\n'
    jq -r '[ .headers.failed_at,
             .headers.partner_id,
             "\(.partition)/\(.offset)",
             (.payload.event_type? // "-"),
             (.payload.device_serial? // "-"),
             .headers.error_code,
             (.headers.error_detail | .[0:90])
           ] | @tsv' <<<"$messages"
} | table

echo
echo "by partner and error:"
jq -r '[.headers.partner_id, .headers.error_code] | @tsv' <<<"$messages" |
    sort | uniq -c | sort -rn
