# 401/403 burst from one line

Category `auth_failure_burst`. Opens when the gateway rejects 20 or more requests with
401 or 403 from the same partner, site and line inside one minute.

## What it usually is

Each production line posts with its own bearer credential. When a line's credential
passes its `exp` time the gateway answers `401 token_expired` to everything from that
line. Operators sometimes try the neighbouring line's credential, which produces
`403 line_scope_mismatch`. Other lines at the same site are unaffected.

Rejected requests never reach Kafka, so there is no DLQ entry and no receipt. The only
record on our side is the gateway log.

## Checks

1. Shape of the burst.

   ```
   cli/error-bursts.sh --since 15m
   ```

   One line, mostly 401 with some 403, constant rate: expired credential.

2. The gateway's own words.

   ```
   cli/es-search.sh 'http_status:401 AND factory_site_id:<site> AND line_id:<line>' -n 3
   ```

   The message reads `credential expired at <UTC time>`. That timestamp is the start of
   the outage and goes in the partner update.

3. Rule out the alternatives.

   | Error code | Meaning |
   | --- | --- |
   | `token_expired` | Credential passed its expiry. Partner rotates. |
   | `invalid_token` | Wrong secret or malformed token. Often a bad rotation. |
   | `unknown_partner` | Token subject is not in our registry. Check onboarding. |
   | `site_scope_mismatch` | Credential used from another site. Possible misuse, escalate. |
   | `line_scope_mismatch` alone, no 401 | Lines swapped credentials after maintenance. |

4. Confirm from the SQL side that the line went quiet.
   `sql/05_line_throughput_drop.sql` lists the line with its drop start. If the line is
   still producing receipts at the usual rate, the failing requests are a second client
   on that line, not the line itself.

## Fix

We cannot rotate a partner's credential. Our part is to tell them quickly and exactly:

- line, site, the expiry time from step 2
- one `trace_id` from a rejected request
- that events posted since then were not recorded and must be re-sent after rotation

In a drill, "rotation" is `cli/faultctl.sh disable expired_credential`.

## Verify

- `cli/error-bursts.sh --since 5m` shows no new rows for the line.
- The line's backlog arrives. Partners re-post rejected events from their outbox; watch
  accepted events for the line rise above normal for a short time.
- `sql/06_incomplete_device_records.sql` shows no devices for that line under
  "stage event never accepted by the gateway" once the backlog has drained. Any that
  remain were never re-sent; send the serial list to the partner.

## Close-out

Record expiry time, time of first 401, time of rotation, number of rejected requests
and how many devices were late. Add the credential's new expiry date to the partner's
calendar entry.

## Prevent

Expiry is a known date. The action item from every one of these is the same: alert on
credentials expiring within seven days, per line, and send the partner a reminder.
