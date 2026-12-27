# Duplicate serial bindings

Category `duplicate_serial`. Opens when the ledger writer rejects 10 or more
`serial.bound` events in two minutes for a partner because the serial is already bound
under a different `event_id`.

## What it usually is

A partner client times out waiting for our 200, then sends the binding again as a new
event instead of repeating the original one. Without an `Idempotency-Key` we cannot
tell that from a second device carrying the same serial, so the ledger keeps the first
binding and records the second as `DUPLICATE_SERIAL`.

The ledger is not damaged. The risk is the other explanation: two physical devices with
one serial, which is a manufacturing problem and must not be dismissed as a retry.

## Checks

1. The pattern. `sql/02_duplicate_serial_retry_pattern.sql`

   | Signal | Retry loop | Genuine collision |
   | --- | --- | --- |
   | `without_idempotency_key` | all of them | mixed |
   | `marked_as_retry` | all or most | none |
   | `median_gap_seconds` | a round number near the client timeout, narrow spread | minutes to hours, wide spread |
   | Lines | same line as the original | often a different line |

2. One pair side by side.

   ```sql
   SELECT a.event_id, a.outcome, a.retry_attempt, a.idempotency_key, a.occurred_at, a.trace_id
     FROM ledger.provisioning_audit a
    WHERE a.device_serial = '<serial>' AND a.event_type = 'serial.bound'
    ORDER BY a.occurred_at;
   ```

   Then `cli/trace.sh <trace_id>` on the duplicate and compare the archived payloads.
   Identical payload apart from `event_id`, `occurred_at` and `retry_attempt` is a retry.

3. Baseline. A handful of same-`event_id` replays per hour is normal and shows as
   `replay_count > 0` on the audit row, not as a duplicate. Do not count those.

## Decide

| Finding | Action |
| --- | --- |
| Retry loop | Partner fixes the client: repeat the same `event_id` and send `Idempotency-Key`. No data repair. |
| Different payloads for the same serial | Stop. Escalate to the partner's quality lead and our manufacturing engineering contact with both payloads. |
| Duplicates on an event type other than `serial.bound` | Outcome is `DUPLICATE_STAGE`; same reasoning, usually the same client bug. |

## Verify

The incident clears on its own once the rate drops below threshold for 90 seconds.
Confirm with the same query that `last_seen` has stopped moving.

## Close-out

Record the count, the gap distribution and the partner's fix. Note in the ticket that
contract 2.0 makes the header mandatory (BR-04) and whether this partner is scheduled
to move.
