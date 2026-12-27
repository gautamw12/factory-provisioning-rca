# Replaying quarantined events

Procedure for putting dead-lettered events back through the pipeline. Used from the
[schema drift](schema-drift-dlq.md) and [reconciliation](ledger-reconciliation-gap.md)
runbooks.

## How replay works

The archiver writes every DLQ message to object storage under `quarantine/` and indexes
it in `ingest.dlq_event`. Replay reads those payloads back, optionally moves a field,
checks each one against the contract, and publishes the ones that pass to
`device.provisioning.raw` on their original partition with a `replayed_from` header.
From there they take the normal path. `replayed_at` is then set on the DLQ row.

Replay is safe to repeat. The ledger is keyed on `event_id`, so an event that is
already recorded is counted as a replay and changes nothing.

## Preconditions

- The cause is fixed. New events from the partner are passing validation.
- You know which events you are replaying: partner, error code, time window.
- If the payload needs changing, the change is a pure rename you can state in one
  line. Anything that needs a value invented is not a replay; it goes back to the partner.

## Steps

1. Count what is waiting.

   ```sql
   SELECT partner_id, error_code, count(*), min(failed_at), max(failed_at)
     FROM ingest.dlq_event WHERE replayed_at IS NULL GROUP BY 1, 2;
   ```

2. Dry run without changes. Expect every event to fail the same way it did originally.
   If some pass, the contract or the partner's enablement changed since they were
   rejected and they can be replayed as they are.

   ```
   cli/replay.sh dlq --partner <partner_id> --error-code <CODE> --dry-run
   ```

3. Dry run with the remap. Expect every event to pass.

   ```
   cli/replay.sh dlq --partner <partner_id> --error-code <CODE> \
       --remap payload.fw_sha256=payload.firmware_hash --dry-run
   ```

   Events still failing are listed with their reason. Leave them in quarantine.

4. Run it without `--dry-run`. Note the published count.

5. Verify within a minute.

   ```
   cli/reconcile.sh 60
   ```

   The partner's `dlq` count has dropped by the published count and `in_ledger` has
   risen by the same amount.

## After

Add the command and counts to the incident ticket. Quarantine objects are kept for the
retention period whether or not they were replayed; they are the audit trail.

## If something goes wrong

| Symptom | Cause | Action |
| --- | --- | --- |
| Replayed events land in the DLQ again | Cause not fixed, or wrong remap | Stop. New DLQ rows carry the same `trace_id`; nothing is lost. Fix and repeat. |
| `selected` is larger than `found in the archive` | Archiver has not flushed yet | Wait ten seconds and rerun. |
| Published count lower than expected | Some events failed the check | Read the "still failing" lines in the output. |
