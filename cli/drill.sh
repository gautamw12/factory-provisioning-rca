#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: drill.sh <fault> [seconds]

Switch one fault on, wait (default 150 s) while the monitor opens an incident, show
what was detected, then switch the fault off again.
USAGE
}

(($#)) || { usage >&2; exit 2; }
case "$1" in -h | --help) usage; exit 0 ;; esac
fault="$1"
seconds="${2:-150}"
need curl jq docker

here="$(dirname "${BASH_SOURCE[0]}")"
started="$(date -u +'%Y-%m-%d %H:%M:%S+00')"
trap '"$here/faultctl.sh" disable "$fault" >/dev/null 2>&1 || true' EXIT

"$here/faultctl.sh" enable "$fault"
echo "fault $fault on at $started, waiting ${seconds}s"
sleep "$seconds"

echo
echo "incidents opened during the drill:"
psql_ro -c "SELECT incident_id, severity, category, title, peak_value,
                   to_char(opened_at AT TIME ZONE 'UTC', 'HH24:MI:SS') AS opened_utc, runbook
              FROM ops.incident_ticket
             WHERE opened_at >= '$started'
             ORDER BY opened_at"

"$here/faultctl.sh" disable "$fault"
trap - EXIT
echo "fault off. Incidents resolve once the signal has been clear for 90s."
