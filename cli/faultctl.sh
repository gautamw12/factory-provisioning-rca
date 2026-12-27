#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: faultctl.sh list
       faultctl.sh enable <fault> [param=value ...]
       faultctl.sh disable <fault>
       faultctl.sh reset
       faultctl.sh stats

Faults: duplicate_serial expired_credential schema_drift consumer_lag pii_leak recon_drift

  cli/faultctl.sh enable schema_drift
  cli/faultctl.sh enable recon_drift rate=0.02
  cli/faultctl.sh enable expired_credential factory_site_id=BRQ1 line_id=L02
USAGE
}

(($#)) || { usage >&2; exit 2; }
need curl jq

call() {
    curl -fsS -X "$1" -H 'Content-Type: application/json' "${@:3}" "$FAULT_URL$2" ||
        die "fault controller at $FAULT_URL rejected the request"
}

case "$1" in
    list)
        call GET /faults |
            jq -r '.[] | [.name, (if .enabled then "ON" else "off" end), .side, (.params | tojson)]
                   | @tsv' |
            table
        ;;
    enable)
        [[ -n "${2:-}" ]] || die "which fault?"
        overrides="$(
            printf '%s\n' "${@:3}" |
                jq -R -n '[inputs | select(length > 0) | capture("^(?<key>[^=]+)=(?<value>.*)$")
                           | {(.key): (.value | tonumber? // .)}] | add // {}'
        )"
        call POST "/faults/$2/enable" -d "$overrides" | jq -c '{name, enabled, params}'
        ;;
    disable)
        [[ -n "${2:-}" ]] || die "which fault?"
        call POST "/faults/$2/disable" | jq -c '{name, enabled}'
        ;;
    reset)
        call POST /faults/reset | jq -r '.[] | "\(.name) off"'
        ;;
    stats)
        call GET /stats | jq .
        ;;
    -h | --help)
        usage
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
