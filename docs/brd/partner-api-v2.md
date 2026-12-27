# Business requirements: Partner provisioning API, contract 2.0

| | |
| --- | --- |
| Document | BRD-PROV-002 |
| Status | Approved for pilot |
| Version | 1.2 |
| Owner | Provisioning platform, partner integration |
| Related | [UAT plan](../uat/uat-plan.md), [UAT cases](../uat/cases.yaml), [contract 2.0 schema](../../contracts/provisioning_event.v2.schema.json) |

## 1. Why we are changing the contract

Three of the six failure modes we drill for trace back to things contract 1.0 allows.

| Failure seen in drills | What 1.0 allowed | Cost when it happened |
| --- | --- | --- |
| Firmware station update renamed `firmware_hash` to `fw_sha256` while still declaring `schema_version` 1.0 | Nothing stops a partner renaming a field; we find out when events hit the DLQ | Every firmware check from the partner dead-lettered until someone noticed. |
| Partner client re-sent a binding after a timeout with a new `event_id` and no `Idempotency-Key` | The header is optional, so a retry is indistinguishable from a second device with the same serial | Duplicate-serial rejections and a manual check of each one |
| Technician emails and operator IDs typed into `metadata.notes` | A 500-character free-text field | Personal data from an EU site reached our ingestion edge and had to be masked there. See [GDPR note](../governance/gdpr-data-handling.md) |

Contract 2.0 closes these at the interface instead of relying on detection afterwards.

## 2. Scope

In scope

- A second published contract version, 2.0, for the provisioning webhook.
- Per-partner enablement so partners migrate one at a time.
- Gateway and validator behaviour for 2.0 traffic.
- Migration of the pilot partner, Pearl Delta Devices (`apac-pearldelta`).

Out of scope

- Retiring contract 1.0. That needs every partner on 2.0 and is a separate decision.
- Changes to the ledger schema. 2.0 events are normalised to the existing columns.
- Partner-side MES changes beyond the payload and header.

## 3. Stakeholders

| Role | Interest |
| --- | --- |
| Partner integration engineers (each partner) | What changes in their payload and client, and when |
| Factory operations leads | No line stoppage during cutover |
| Platform engineering / SRE | Rollout mechanics, rollback, alert noise |
| Data protection officer | Removal of free text from EU sites |
| Support analysts | Clear errors they can act on at 03:00 |

## 4. Current and target behaviour

| Area | Contract 1.0 (current) | Contract 2.0 (target) |
| --- | --- | --- |
| Firmware digest field | `payload.firmware_hash` | `payload.fw_sha256` |
| Idempotency | `Idempotency-Key` header optional | Header mandatory, rejected with HTTP 400 if absent |
| Operator information | Free text in `metadata.notes` | Opaque `metadata.operator_ref` (`op_` + 16 hex) and coded `metadata.rework_code` |
| Version acceptance | 1.0 for everyone | Per partner: 1.0 only, or 1.0 and 2.0 |
| Unknown version | Schema violation on `schema_version` | Distinct `UNSUPPORTED_SCHEMA_VERSION` error |

## 5. Business requirements

| ID | Requirement | Priority | Acceptance |
| --- | --- | --- | --- |
| BR-01 | A 2.0 firmware event carries the digest as `fw_sha256`. The platform stores it in the same ledger column as before, so reports and downstream consumers do not change. A 2.0 payload that still uses `firmware_hash` is rejected. | Must | UAT-V2-01, 02, 03 |
| BR-02 | A partner enabled for 2.0 can keep sending 1.0. Both versions from the same partner are accepted for the whole migration window. | Must | UAT-V2-04 |
| BR-03 | 2.0 is switched on per partner through configuration, without a code deploy. A partner that is not enabled, or a version that was never published, gets `UNSUPPORTED_SCHEMA_VERSION`, with the partner and version in the message. | Must | UAT-V2-05, 06 |
| BR-04 | On 2.0 the `Idempotency-Key` header is mandatory. A request without it fails synchronously with HTTP 400 `idempotency_key_required` and nothing is queued. The header stays optional on 1.0. | Must | UAT-V2-07, 08, 09 |
| BR-05 | Two deliveries with the same key produce one ledger record and no duplicate alert. | Must | UAT-V2-14 |
| BR-06 | 2.0 has no free-text field. `notes` is rejected; `operator_ref` accepts only the opaque format. | Must | UAT-V2-10, 11 |
| BR-07 | The ingestion PII guardrail keeps running on 1.0 traffic until 1.0 is retired. | Must | UAT-V2-12 |
| BR-08 | Rejected 2.0 events are quarantined with their error and can be replayed after the partner or the configuration is corrected. | Must | UAT-V2-15 |
| BR-09 | A payload that declares 1.0 but uses 2.0 field names is still rejected, and the error names both the missing and the unexpected field so the cause is obvious from one DLQ message. | Should | UAT-V2-13 |
| BR-10 | Rollback is a configuration change: disabling 2.0 for a partner returns it to 1.0 only. Events accepted before the rollback stay in the ledger; events rejected after it are replayable. | Must | UAT-V2-16 |
| BR-11 | `schema_version` is recorded per event in the gateway log and the receipt index so adoption can be reported per partner. | Should | UAT-V2-17 |

## 6. Non-functional requirements

| ID | Requirement |
| --- | --- |
| NFR-01 | Validating a 2.0 event adds no more than 1 ms at p95 compared with 1.0. |
| NFR-02 | Enabling or disabling a partner takes effect within one validator restart (under 30 seconds) and needs no partner action. |
| NFR-03 | No change to partition assignment: events stay on their site's partition whatever the version. |

## 7. Assumptions and dependencies

- Partners can add an HTTP header to their existing client. Confirmed with the pilot partner.
- `operator_ref` is generated by the partner's MES. We never receive the mapping from reference to person.
- The validator reads enabled partners from `CONTRACT_V2_PARTNERS` and from `accepted_schema_versions` in the partner registry.

## 8. Rollout

1. UAT in the test stack against the cases in `docs/uat/cases.yaml`. Exit: all cases pass, sign-off recorded.
2. Enable 2.0 for the pilot partner only. Partner sends 2.0 from one line (SZX2 L01) for one shift while the other lines stay on 1.0.
3. Review after one shift: DLQ rate for the partner, duplicate bindings, compliance alerts. Go or no-go for the remaining lines.
4. Offer 2.0 to the remaining partners with four weeks' notice. EU sites first, because BR-06 removes their exposure.

Rollback at any step is step 2 in reverse: remove the partner from `CONTRACT_V2_PARTNERS`, restart the validator, replay anything quarantined in between.

## 9. Risks

| Risk | Likelihood | Impact | Mitigation |
| --- | --- | --- | --- |
| Partner sends 2.0 before being enabled | Medium | Events quarantined, line unaffected | Distinct error (BR-03), DLQ alert within two minutes, replay (BR-08) |
| Partner client omits the header on some code paths | Medium | Synchronous 400s on those paths | Fails loudly at the partner (BR-04); covered in partner test checklist |
| Mixed 1.0 and 2.0 from one partner hides a regression | Low | Harder triage | `schema_version` on every log line and receipt (BR-11) |
| Free text reappears in another field | Low | PII exposure | 2.0 schema sets `additionalProperties: false` on metadata; guardrail stays on for 1.0 (BR-07) |

## 10. Open questions

- Date for retiring 1.0. Proposed: two quarters after the last partner is enabled.
- Whether `rework_code` needs a shared code list across partners or stays partner-defined.

## Change log

| Version | Change |
| --- | --- |
| 1.0 | First draft after the schema-drift drill |
| 1.1 | Added BR-09 and BR-11 after analyst review; split idempotency into BR-04 and BR-05 |
| 1.2 | Rollback requirement (BR-10) added at SRE request; approved for pilot |
