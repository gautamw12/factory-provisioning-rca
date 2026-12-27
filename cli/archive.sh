#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: archive.sh ls [prefix]
       archive.sh cat <object_key>

Browse the payload archive in object storage. Keys are partitioned as
  raw/dt=YYYY-MM-DD/region=<region>/partner_id=<partner>/p<partition>-<offset>.jsonl.gz
  quarantine/dt=YYYY-MM-DD/region=<region>/partner_id=<partner>/...

  cli/archive.sh ls raw/dt=$(date -u +%F)/region=EMEA/
  cli/archive.sh cat <key> | jq -c 'select(.payload.device_serial == "BR1K3F00000A")'
USAGE
}

(($#)) || { usage >&2; exit 2; }
case "$1" in
    ls | cat) ;;
    -h | --help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
esac
need docker

"${COMPOSE[@]}" exec -T archiver python -m provisioning.archive "$@"
