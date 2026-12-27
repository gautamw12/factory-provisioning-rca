#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: error-bursts.sh [--since 30m] [--threshold 20]

Bucket rejected webhooks from the gateway log per minute, partner, site, line and
status code, and flag any bucket at or above the threshold.
USAGE
}

since=30m
threshold=20
while (($#)); do
    case "$1" in
        --since) since="$2"; shift ;;
        --threshold) threshold="$2"; shift ;;
        -h | --help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
    shift
done
need docker jq awk

service_logs "$since" gateway |
    jq -R -r '
        fromjson?
        | select(.event == "webhook_rejected")
        | [ .ts[0:16],
            (.partner_id // "unknown"),
            (.factory_site_id // "-"),
            (.line_id // "-"),
            .http_status,
            .error_code
          ]
        | @tsv' |
    awk -F'\t' -v OFS='\t' -v threshold="$threshold" '
        { count[$0]++ }
        END {
            for (key in count) {
                flag = count[key] >= threshold ? "BURST" : ""
                print key, count[key], flag
            }
        }' |
    sort |
    {
        printf 'MINUTE\tPARTNER\tSITE\tLINE\tSTATUS\tCODE\tCOUNT\tFLAG\n'
        cat
    } |
    table
