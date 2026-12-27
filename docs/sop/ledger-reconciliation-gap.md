# Accepted events missing from the ledger

Category `reconciliation_gap`, SEV1. Opens when five or more events for a partner were
accepted by the gateway with 200 OK, are older than the ledger writer's watermark for
their site, and are neither in the ledger, nor in the DLQ, nor recorded as duplicates.

This is the one failure that produces no error anywhere. The partner got a 200. The
validator passed the event. The ledger writer logged nothing. It only shows when the
gateway's receipts are compared with the ledger.

## Reconciliation statuses

| Status | Meaning | Expected? |
| --- | --- | --- |
| `IN_LEDGER` | The event's id is on the device record | yes |
| `DLQ` | Rejected by the validator, waiting for replay | explained |
| `DUPLICATE_SERIAL`, `DUPLICATE_STAGE` | Ledger refused it as a duplicate | explained |
| `IN_FLIGHT` | Newer than the site's ledger watermark, still in Kafka | yes |
| `AUDIT_WITHOUT_LEDGER` | Ledger writer recorded the event as committed but the device record lacks it | **no** |
| `MISSING` | Older than the watermark and never reached the ledger writer | **no** |

## Checks

1. Size and shape.

   ```
   cli/reconcile.sh 30
   ```

   MCP: `reconcile_ledger`. Then `sql/01_receipt_ledger_reconciliation.sql` for the
   split by event type.

2. Read the shape before reading any code.

   | Shape | Points at |
   | --- | --- |
   | Every partner, same small percentage | Our side, not a partner |
   | One event type only | The write path for that stage |
   | `AUDIT_WITHOUT_LEDGER`, no `MISSING` | Ledger writer handled the event and lost the device write |
   | `MISSING`, no audit row | Lost between validator and ledger writer: offsets skipped or topic truncated |
   | One site only, growing with lag | Probably still in flight; check `cli/consumer-lag.sh` before believing it |

3. One event end to end.

   ```
   cli/trace.sh <trace_id>
   ```

   For the partial-commit case the trace reads: gateway `webhook_accepted` 200, receipt
   present, no dead letter, audit row `COMMITTED`, device status short of `ACTIVATED`.

4. Logs around the audit timestamp.

   ```
   cli/tail-errors.sh --since 30m ledger-writer
   ```

   Expect nothing. An audit row marked committed with no matching device write and no
   error means a transaction was partly rolled back and the failure was swallowed.

5. When it started.

   ```sql
   SELECT date_trunc('minute', received_at) AS minute, count(*)
     FROM reporting.receipt_reconciliation
    WHERE received_at > now() - interval '2 hours'
      AND recon_status IN ('AUDIT_WITHOUT_LEDGER', 'MISSING')
    GROUP BY 1 ORDER BY 1;
   ```

   Line the first minute up against deploys and configuration changes.

## Fix

The cause is in the ledger writer and belongs to engineering. Give them: start time,
affected event type, rate, three trace ids, and the fact that the audit row survives
while the device write does not. In a drill the fix is
`cli/faultctl.sh disable recon_drift`.

## Repair

Do this only after new events reconcile cleanly for five minutes.

```
cli/replay.sh recon --since-minutes 120 --dry-run
cli/replay.sh recon --since-minutes 120
```

The archived payload of each affected event is re-published. The ledger writer applies
a stage it has an audit row for but no device write, and logs `stage_repaired_on_replay`.
Events that are already complete are counted as replays and change nothing.

## Verify

```
cli/reconcile.sh 120
```

`audit_without_ledger` and `missing` are zero for every partner. The incident resolves
90 seconds later. Spot-check two of the original trace ids: device status `ACTIVATED`.

## Close-out

Record first and last affected event, count per partner, the engineering fix reference,
the replay command and the reconciliation output after repair. The ticket is not
closed on "alert cleared"; it is closed on the reconciliation showing zero.

## Known limit

`IN_FLIGHT` relies on the newest event the ledger writer has recorded for the site. If
a site stops sending altogether, its last few events cannot be distinguished from lost
ones until traffic resumes.
