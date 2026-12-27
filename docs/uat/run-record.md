# UAT run record: contract 2.0

| | |
| --- | --- |
| Plan | [uat-plan.md](uat-plan.md) |
| Run date | 2026-12-27 |
| Environment | Local compose stack, clean volumes, simulator at default rate (about 100 events/s) |
| Pilot partner | `apac-pearldelta`, SZX2 L01 |
| Result | Pass, two defects found and closed during the cycle |

## Automated cases

`python -m pytest tests/uat -v`: 18 passed (13 cases, some covering more than one
event, plus the traceability and numbering checks).

| Case | Requirement | Result |
| --- | --- | --- |
| UAT-V2-01 | BR-01 | Pass |
| UAT-V2-02 | BR-01 | Pass |
| UAT-V2-03 | BR-01 | Pass |
| UAT-V2-04 | BR-02 | Pass |
| UAT-V2-05 | BR-03 | Pass |
| UAT-V2-06 | BR-03 | Pass |
| UAT-V2-07 | BR-04 | Pass |
| UAT-V2-08 | BR-04 | Pass |
| UAT-V2-09 | BR-04 | Pass |
| UAT-V2-10 | BR-06 | Pass |
| UAT-V2-11 | BR-06 | Pass |
| UAT-V2-12 | BR-07 | Pass |
| UAT-V2-13 | BR-09 | Pass |

## Stack cases

Times are UTC on the run date.

| Case | Requirement | What was done | Observed | Result |
| --- | --- | --- | --- | --- |
| UAT-V2-14 | BR-05 | 06:43 posted `serial.bound` for `SZ1UAT000014` twice with the same `Idempotency-Key` | Both 200. One audit row, `COMMITTED`, `replay_count` 1. Device `BOUND`. No `duplicate_rejected` log line. | Pass |
| UAT-V2-15 | BR-08 | 06:43 posted a 2.0 `firmware.verified` for the same serial before enablement; enabled the partner; replayed | 200 at gateway. DLQ entry `UNSUPPORTED_SCHEMA_VERSION`, "partner apac-pearldelta is not enabled for contract 2.0". After enablement dry run reported 1 of 1 passing; replay published 1. Device `FIRMWARE_VERIFIED` with digest in `firmware_hash`; DLQ row marked replayed. | Pass |
| UAT-V2-16 | BR-10 | 06:44 posted a 2.0 activation (enabled), disabled the partner, posted a 2.0 binding and a 1.0 binding | Activation in ledger, device `ACTIVATED`, and still there after rollback. 2.0 binding for `SZ1UAT000016` quarantined as `UNSUPPORTED_SCHEMA_VERSION`. 1.0 binding for `SZ1UAT000017` in ledger. Reconciliation over 10 minutes: 0 missing, 0 audit-without-ledger for all partners. | Pass |
| UAT-V2-17 | BR-11 | Searched the log index and the receipt index for 2.0 | Three `webhook_accepted` lines with `schema_version` 2.0; receipts for the partner show 1.0: 14,462 and 2.0: 4. | Pass |

No incident opened for any partner during the run, including across the two
validator restarts used for enablement and rollback.

## Defects

| ID | Severity | Found in | Description | Resolution |
| --- | --- | --- | --- | --- |
| D-01 | Major | UAT-V2-15 dry run | For a few seconds after a replay, the reconciliation reported the replayed events as `MISSING`: their DLQ row was already marked replayed but the ledger had not processed them yet. Running `replay.sh recon` in that window selected them a second time. Harmless because replay is idempotent, but the number shown to the analyst was wrong. | Reconciliation now treats an event replayed in the last two minutes as `IN_FLIGHT`. Retested, pass. |
| D-02 | Minor | Analyst workstation | Shell tools assumed `column` is installed. | Tools fall back to tab-separated output when it is missing. |

## Deviations

None.

## Left in the environment

One quarantined 2.0 event from UAT-V2-16 (`SZ1UAT000016`) is intentionally not
replayed; it is the evidence for the rollback case.

## Sign-off

| Role | Name | Date | Decision |
| --- | --- | --- | --- |
| Support analyst (executed) | | | |
| Platform engineer | | | |
| Partner integration lead | | | |
| Product owner | | | |
