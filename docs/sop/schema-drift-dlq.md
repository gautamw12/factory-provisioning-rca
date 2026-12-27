# Contract violations routing a partner's events to the DLQ

Category `dlq_spike`. Opens when one partner has 20 or more dead-lettered events with
the same error code inside two minutes.

## What it usually is

A partner changed their payload without telling us. The gateway still answers 200,
because it only checks credentials and scope, so the partner sees nothing wrong. The
validator rejects the event and it sits in `device.provisioning.dlq`. The devices are
real and were built correctly; our record of them is incomplete.

## Checks

1. Who and what.

   ```
   cli/dlq-peek.sh -n 10
   ```

   MCP: `dlq_summary`. Note partner, `error_code`, the first violation and `first_seen`.

2. Read one rejected payload against the contract.

   ```
   cli/dlq-peek.sh -n 1 --partner <partner_id> --raw | jq -c .payload | cli/check-contract.sh -
   ```

   A renamed field shows up as a pair: one field missing, one field not in the contract.

3. Which event types and lines. If only `firmware.verified` fails on every line, the
   change is in one station type's software, not in a single station.

   ```sql
   SELECT event_type, line_id, count(*), min(failed_at), max(failed_at)
     FROM ingest.dlq_event
    WHERE partner_id = '<partner_id>' AND replayed_at IS NULL
    GROUP BY 1, 2 ORDER BY 1, 2;
   ```

4. Is the partner sending the same event type correctly anywhere else? If some lines
   pass, ask what differs on those lines.

5. Impact on devices: `sql/06_incomplete_device_records.sql`. Devices from this partner
   will show a missing firmware check while activations keep arriving.

## Decide

| What the payload shows | Meaning | Action |
| --- | --- | --- |
| Declares 1.0, uses a 2.0 field name (`fw_sha256`) | Partner shipped part of the 2.0 change early | Partner reverts or completes the move to 2.0; we replay with a remap |
| Declares 2.0, partner not enabled (`UNSUPPORTED_SCHEMA_VERSION`) | Partner cut over before we enabled them | If UAT for this partner is signed off, enable them; otherwise partner reverts |
| Unrelated field wrong (bad serial format, bad enum) | Partner bug | Partner fixes; replay only if the corrected value can be derived |
| `PARTNER_MISMATCH` | Credential used for another partner's payload | Treat as a security question, escalate before replaying anything |

## Fix and repair

Nothing is replayed until new events from the partner pass validation. Check with
`cli/dlq-peek.sh` that `failed_at` has stopped advancing.

Then follow [dlq-replay.md](dlq-replay.md). For the rename case:

```
cli/replay.sh dlq --partner <partner_id> --error-code SCHEMA_VIOLATION \
    --remap payload.fw_sha256=payload.firmware_hash --dry-run
```

## Verify

- `dlq_summary` shows `replayed` equal to `events` for the partner.
- `sql/06_incomplete_device_records.sql` no longer lists the partner under
  "stage event in DLQ".
- `sla_status` for the partner is back inside the DLQ-rate limit for the current window.

## Close-out

Record in the ticket: first and last rejected event time, number of events and devices,
the exact field change, who at the partner confirmed the fix, and the replay command
used. If this was a partial 2.0 change, link the ticket from the partner's row in the
2.0 rollout plan.

## Escalate when

- More than one partner starts failing the same way at the same time. That is our
  validator or contract file, not the partners.
- The partner cannot say what changed within 30 minutes and a line is waiting on it.
