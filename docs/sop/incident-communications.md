# Incident updates: who gets what

The same incident is described three ways. Engineers need the mechanism, partners need
to know what to change, operations leadership needs impact and time. Writing one
message for all three serves none of them.

## Cadence

| Severity | First update | Then |
| --- | --- | --- |
| SEV1 | within 15 minutes | every 30 minutes until mitigated |
| SEV2 | within 30 minutes | every hour until mitigated |
| SEV3 | same shift | on resolution |

Every update states the time of the next one. Times are UTC with the partner's local
time in brackets on partner mail.

## Rules that apply to every audience

- Say what is not affected. It is usually the first thing the reader wants to know.
- Numbers come from a query or a tool result, with the window stated.
- "We do not know yet" is an acceptable sentence. A guess presented as a cause is not.
- No blame in writing. Describe what the systems did.

## Partner engineering

They need: what we received, what we did with it, what they must change, one example
they can look up in their own logs.

> Subject: [INC-001042] firmware.verified events from SZX2 rejected since 06:21 UTC
>
> Since 06:21 UTC (14:21 Shenzhen) every `firmware.verified` event from SZX2 has failed
> our contract check. The payload declares schema 1.0 but carries `fw_sha256` where 1.0
> expects `firmware_hash`. Bindings and activations are unaffected. 1,792 events are
> held in quarantine; nothing is lost.
>
> Example: trace `d4ada18e82174c639279b0ae6b94a934`, serial `SZ2KTA0000HH`.
>
> Can you confirm whether the firmware stations were updated around 06:20? Once events
> arrive with `firmware_hash` again we will replay the quarantined ones; you do not need
> to re-send. Next update 07:15 UTC.

## Internal engineering / SRE

They need: the observation, how it was confirmed, what has been ruled out, what is
being asked of them.

> INC-001047 reconciliation gap, SEV1, all five partners.
> 0.8% of `device.activated` accepted since 07:02 have an audit row `COMMITTED` and no
> activation on the device record. No `MISSING`, no DLQ, no ledger-writer errors.
> Other event types reconcile. Lag normal on all partitions.
> Traces: `c3c95fa2…`, `f2f5fa9a…`, `0a55676f…`.
> Reads like a partial rollback in the activation write path with the exception
> swallowed. Need someone on the ledger writer. Repair plan is `replay.sh recon` once
> new events are clean.

## Operations leadership

They need: impact on production and on the SLA, whether it is contained, when they
will hear more. No mechanism unless they ask.

> Halden Cork line L03 has not been able to record devices since 08:14 UTC because its
> access credential expired. Lines L01 and L02 are normal. About 360 devices built on
> L03 in that time are not yet in our records; they will be once Halden renews the
> credential, which their integration team is doing now. No other partner is affected.
> Next update 09:00 UTC.

## Data protection officer

Facts only, same working day, no assessment of reportability.

> Between 06:21 and 06:24 UTC, Moravia Precision (BRQ1, Brno, in GDPR scope) sent 506
> events containing technician email addresses, operator IDs and in 177 cases phone
> numbers in `metadata.notes`. All values were masked at the gateway before storage.
> I have checked one archived payload and searched the log index; no clear-text values
> were found. Partner has been asked to stop. Evidence attached: alert summary, trace
> id, archive object key.

## Resolution note

One paragraph, all audiences: what happened, start and end, how many devices or events,
whether any data needs repair and whether that is done, link to the postmortem.
