#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: tail-errors.sh [-f] [--since 10m] [--partner ID] [--level error] [service ...]

Print warning and error lines from the pipeline containers as one row per event:
time, service, level, event, code, partner, trace_id, message.

  -f              keep following new log lines
  --since SPAN    how far back to read (default 10m)
  --partner ID    only lines for this partner_id
  --level LEVEL   error = errors only, warning = warnings and errors (default)
USAGE
}

follow=()
since=10m
partner=""
level=warning
services=()

while (($#)); do
    case "$1" in
        -f) follow=(-f) ;;
        --since) since="$2"; shift ;;
        --partner) partner="$2"; shift ;;
        --level) level="$2"; shift ;;
        -h | --help) usage; exit 0 ;;
        -*) usage >&2; exit 2 ;;
        *) services+=("$1") ;;
    esac
    shift
done
((${#services[@]})) || services=("${PIPELINE_SERVICES[@]}")
need docker jq

service_logs "$since" "${follow[@]}" "${services[@]}" |
    jq -R -r --unbuffered --arg partner "$partner" --arg level "$level" '
        fromjson?
        | select(.level == "error" or ($level == "warning" and .level == "warning"))
        | select($partner == "" or .partner_id == $partner)
        | [ .ts,
            .service,
            .level,
            .event,
            (.error_code // .http_status // "-" | tostring),
            (.partner_id // "-"),
            (.trace_id // "-"),
            (.message // "")
          ]
        | @tsv'
