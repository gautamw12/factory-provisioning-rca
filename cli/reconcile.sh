#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: reconcile.sh [minutes]

Compare gateway receipts with the ledger for the last N minutes (default 30). Prints
one row per partner and a sample of events that were accepted with 200 OK but are not
in the ledger and have no DLQ or duplicate explanation.
USAGE
}

case "${1:-}" in -h | --help) usage; exit 0 ;; esac
minutes="${1:-30}"
[[ "$minutes" =~ ^[0-9]+$ ]] || die "minutes must be a whole number"
need docker

psql_ro -v minutes="$minutes" <<'SQL'
SELECT partner_id,
       count(*) AS received,
       count(*) FILTER (WHERE recon_status = 'IN_LEDGER') AS in_ledger,
       count(*) FILTER (WHERE recon_status = 'DLQ') AS dlq,
       count(*) FILTER (WHERE recon_status LIKE 'DUPLICATE%') AS duplicate,
       count(*) FILTER (WHERE recon_status = 'IN_FLIGHT') AS in_flight,
       count(*) FILTER (WHERE recon_status = 'AUDIT_WITHOUT_LEDGER') AS audit_without_ledger,
       count(*) FILTER (WHERE recon_status = 'MISSING') AS missing
  FROM reporting.receipt_reconciliation
 WHERE received_at > now() - make_interval(mins => :minutes)
 GROUP BY partner_id
 ORDER BY partner_id;

SELECT recon_status, partner_id, line_id, device_serial, event_type,
       to_char(received_at AT TIME ZONE 'UTC', 'HH24:MI:SS') AS received_utc, trace_id
  FROM reporting.receipt_reconciliation
 WHERE received_at > now() - make_interval(mins => :minutes)
   AND recon_status IN ('MISSING', 'AUDIT_WITHOUT_LEDGER')
 ORDER BY received_at DESC
 LIMIT 15;
SQL
