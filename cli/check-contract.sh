#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() {
    cat <<USAGE
usage: check-contract.sh <payload.json | -> [1.0 | 2.0]

Check a webhook payload against the published contract using jq only. The contract
version is taken from the payload's schema_version unless given. Prints one line per
violation and exits 1, or prints OK and exits 0.

  cli/check-contract.sh payload.json
  jq .firmware_verified_drifted tests/fixtures/events.json | cli/check-contract.sh -
  cli/dlq-peek.sh --raw | jq -c .payload | cli/check-contract.sh - 1.0
USAGE
}

(($#)) || { usage >&2; exit 2; }
case "$1" in -h | --help) usage; exit 0 ;; esac
need jq

input="$1"
[[ "$input" == "-" ]] && input=/dev/stdin
payloads="$(jq -c . "$input")" || die "input is not valid JSON"
forced="${2:-}"
status=0

while IFS= read -r payload; do
    version="${forced:-$(jq -r '.schema_version // "1.0"' <<<"$payload")}"
    schema="$ROOT/contracts/provisioning_event.v${version%%.*}.schema.json"
    [[ -f "$schema" ]] || die "no published contract for schema_version $version"

    violations="$(
        jq -r --slurpfile schema "$schema" '
            def problems($rules; $path):
                . as $obj
                | ($rules.required // [] | map(select($obj[.] == null)
                    | "\($path)\(.): required field is missing"))
                + (if $rules.additionalProperties == false
                   then $obj | keys | map(select($rules.properties[.] == null)
                        | "\($path)\(.): field is not part of the contract")
                   else [] end)
                + ($rules.properties // {} | to_entries | map(
                    .key as $key | .value as $rule | $obj[$key]
                    | select(. != null)
                    | if $rule.const != null and . != $rule.const then
                          "\($path)\($key): expected \($rule.const | tojson), got \(tojson)"
                      elif $rule.enum != null and (. as $v | $rule.enum | index($v) | not) then
                          "\($path)\($key): \(tojson) is not one of \($rule.enum | tojson)"
                      elif $rule.pattern != null and type != "string" then
                          "\($path)\($key): expected a string, got \(type)"
                      elif $rule.pattern != null and (test($rule.pattern) | not) then
                          "\($path)\($key): \(tojson) does not match \($rule.pattern)"
                      else empty end));

            $schema[0] as $s
            | { "serial.bound": "serial_bound",
                "firmware.verified": "firmware_verified",
                "device.activated": "device_activated" }[.event_type // ""] as $def
            | problems($s; "")
              + (if $def and (.payload | type) == "object"
                 then .payload | problems($s["$defs"][$def]; "payload.") else [] end)
              + (if (.metadata | type) == "object"
                 then .metadata | problems($s.properties.metadata; "metadata.") else [] end)
            | .[]' <<<"$payload"
    )"

    label="$(jq -r '"\(.event_type // "?") \(.device_serial // "?")"' <<<"$payload")"
    if [[ -z "$violations" ]]; then
        echo "OK    contract $version  $label"
    else
        status=1
        echo "FAIL  contract $version  $label"
        awk '{ print "      " $0 }' <<<"$violations"
    fi
done <<<"$payloads"

exit "$status"
