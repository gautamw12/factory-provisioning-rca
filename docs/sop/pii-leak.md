# Personal data detected in partner payloads

Category `pii_leak`. Opens on the first compliance alert for a partner in a two-minute
window. One finding is enough; there is no acceptable rate.

## What has already happened by the time you read this

The gateway scans free-text metadata on every request. Emails, operator IDs and phone
numbers are replaced with salted tokens before the payload is written to Kafka, the
archive or the log index. The alert row in `ops.compliance_alert` records the field,
the type and a count, never the value.

So this runbook is not about containing a spill inside our systems. It is about
stopping the partner sending the data, confirming the masking held, and leaving the
record the data protection officer needs.

## Checks

1. Scope. `sql/08_pii_alerts_by_field.sql`

   Note partner, site, whether the site is in GDPR scope, the field, the types, first
   and last detection, and the share of the partner's events affected.

2. One event. Take a `trace_id` from `ops.compliance_alert` and run `cli/trace.sh`.
   Open the archived object named on the receipt and confirm the field holds tokens
   such as `<email:3f9a1c7e2b6d>`.

3. Confirm nothing slipped past the patterns. Take the `archive_object` of two or
   three affected receipts and search the stored notes for raw forms.

   ```
   cli/archive.sh cat <object_key> \
     | jq -r '.payload.metadata.notes // empty' \
     | grep -E '@|OP-[0-9]{6}|\+[0-9]{2}'
   ```

   No output is the expected result. Any line printed is a value the guardrail did not
   recognise: stop and escalate, because that value is now in the archive.

   Cross-check the counts. Receipts carrying redactions should match the alert count.

   ```sql
   SELECT count(*) FROM ingest.webhook_receipt
    WHERE partner_id = '<partner_id>' AND received_at > now() - interval '1 hour'
      AND pii_redactions > 0;
   ```

4. What changed at the partner. A sudden start on every line usually means a station
   software update that began filling `notes` automatically. Ask for the change record.

## Actions, in order

1. Tell the DPO the same working day. Give them the output of step 1, the trace id
   from step 2, and the result of step 3. They decide whether anything is reportable.
   Do not make that call yourself and do not describe it as a breach in partner mail.
2. Tell the partner's integration lead what we received, in which field, from when,
   and that we masked it. Ask them to stop populating the field with names or contact
   details. Use the partner template in
   [incident-communications.md](incident-communications.md).
3. Confirm it has stopped: `last_detected` no longer advances.
4. Add the incident to the processing record with the dates and the DPO's decision.

## Verify

The incident resolves 90 seconds after the last finding leaves the two-minute window.
Re-run step 1 an hour later to make sure the partner's fix covered every line.

## Close-out

Ticket must contain: field and types, first and last detection, event count, proof of
masking (one archived object key), DPO decision and date, partner confirmation.

## Notes

- Tokens are pseudonymised, not anonymous. The same operator ID always produces the
  same token so events can still be correlated. They stay personal data and follow the
  retention schedule in the [GDPR note](../governance/gdpr-data-handling.md).
- Contract 2.0 removes the free-text field altogether (BR-06). A partner with repeat
  findings is a candidate for early migration.
