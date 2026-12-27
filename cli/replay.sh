#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: replay.sh dlq   [--partner ID] [--error-code CODE] [--since-minutes N]
                       [--remap src.path=dst.path] [--dry-run]
       replay.sh recon [--partner ID] [--since-minutes N] [--dry-run]

Re-publish archived events to the raw topic once the cause is fixed. "dlq" reads
quarantined payloads, "recon" reads events the reconciliation flags as accepted but
not in the ledger. Always run with --dry-run first.

  cli/replay.sh dlq --partner apac-pearldelta --error-code SCHEMA_VIOLATION \\
      --remap payload.fw_sha256=payload.firmware_hash --dry-run
USAGE
}

(($#)) || { usage >&2; exit 2; }
case "$1" in -h | --help) usage; exit 0 ;; esac
need docker

"${COMPOSE[@]}" exec -T validator python -m provisioning.replay "$@"
