#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: consumer-lag.sh [group] [--threshold 1500] [--watch SECONDS]

Show per-partition lag for a consumer group (default ledger-writer) with the factory
site each partition belongs to. Exits 1 if any partition is at or above the threshold.
USAGE
}

group=ledger-writer
threshold=1500
watch=0
while (($#)); do
    case "$1" in
        --threshold) threshold="$2"; shift ;;
        --watch) watch="$2"; shift ;;
        -h | --help) usage; exit 0 ;;
        -*) usage >&2; exit 2 ;;
        *) group="$1" ;;
    esac
    shift
done
need docker awk

sites="$(psql_ro -At -F $'\t' -c \
    'SELECT kafka_partition, factory_site_id, partner_id FROM ref.factory_site')"

report() {
    rpk group describe "$group" |
        awk -v OFS='\t' -v threshold="$threshold" -v sites="$sites" '
            BEGIN {
                n = split(sites, rows, "\n")
                for (i = 1; i <= n; i++) {
                    split(rows[i], f, "\t")
                    site[f[1]] = f[2]
                    partner[f[1]] = f[3]
                }
                print "TOPIC", "PARTITION", "SITE", "PARTNER", "COMMITTED", "END", "LAG", "FLAG"
            }
            $1 == "TOPIC" {
                for (i = 1; i <= NF; i++) col[$i] = i
                next
            }
            ("LAG" in col) && NF >= col["LAG"] {
                lag = $(col["LAG"])
                owner = ($1 ~ /^device\.provisioning/) ? $2 : ""
                flag = (lag + 0 >= threshold) ? "LAGGING" : ""
                if (flag != "") breached = 1
                print $1, $2, (owner in site ? site[owner] : "-"), \
                      (owner in partner ? partner[owner] : "-"), \
                      $(col["CURRENT-OFFSET"]), $(col["LOG-END-OFFSET"]), lag, flag
            }
            END { exit breached }' |
        table
}

if ((watch > 0)); then
    while true; do
        date -u +'%Y-%m-%dT%H:%M:%SZ'
        report || true
        echo
        sleep "$watch"
    done
fi
report
