# Personal data handling at the ingestion edge

An engineering note on how the platform treats personal data that arrives in partner
payloads. It describes what the system does and why. It is not legal advice; whether an
event is reportable is the data protection officer's decision.

## Why this exists

The provisioning webhook is about devices: serials, firmware digests, credential
references. None of that is personal data. Contract 1.0 also carries
`metadata.notes`, a free-text field for station remarks, and free text is where people
put names. In the `pii_leak` drill a partner's station software starts writing
technician email addresses, operator IDs and phone numbers into that field.

Two of the five sites are in the EU (Cork and Brno). Their technicians are data
subjects under the GDPR whoever they work for, and we have no use for their contact
details.

## Position

We do not need this data, so the design goal is not to hold it at all.

| Principle | GDPR reference | What the platform does |
| --- | --- | --- |
| Data minimisation | Art. 5(1)(c) | Clear-text values are replaced at the gateway, before the first write to Kafka |
| Data protection by design and by default | Art. 25 | Masking is always on, for every region; contract 2.0 removes the free-text field |
| Security of processing | Art. 32 | Pseudonymisation with a keyed hash; salt supplied through the environment, not the repo |
| Storage limitation | Art. 5(1)(e) | Retention schedule below |
| Accountability | Art. 5(2), Art. 30 | Every masking event is recorded in `ops.compliance_alert` with field, type and count |

Masking applies to all regions because one behaviour is easier to reason about than
five. `gdpr_scope` on the alert tells the DPO which findings concern EU sites.

## What the guardrail does

`provisioning/pii.py`, called by the gateway on every accepted request.

1. Walk every string under `metadata`, including nested objects and lists.
2. Match three patterns: email addresses, operator IDs of the form `OP-` plus six
   digits, and international phone numbers.
3. Replace each match with a token: the type and the first 12 hex characters of
   HMAC-SHA256 over the lower-cased value, keyed with `PII_HASH_SALT`.
   `jana.novakova@…` becomes `<email:3f9a1c7e2b6d>`.
4. Publish the masked payload to the raw topic with a `pii_redactions` header.
5. Publish an alert to `compliance.alerts` with the field path, type and count.
   The alert never includes the value.

The same value always produces the same token, so an analyst can still see that 40
events involve one operator without knowing who that is.

## What is stored where

| Store | Clear-text value | Token | Alert metadata |
| --- | --- | --- | --- |
| Gateway memory | for the duration of the request | | |
| Kafka raw / validated / DLQ topics | no | yes | header count |
| Object storage archive | no | yes | |
| PostgreSQL ledger | no | no, `notes` is not stored | |
| `ingest.webhook_receipt` | no | no | `pii_redactions` count |
| `ops.compliance_alert` | no | no | field, type, count, site scope |
| Log index | no | no | `pii_redacted` event with types and fields |

## Tokens are still personal data

A keyed hash is pseudonymisation in the sense of Art. 4(5): the data can no longer be
attributed to a person without additional information, and that information, the salt,
is kept separately. Recital 26 is explicit that pseudonymised data remains personal
data. Consequences:

- Tokens follow the retention schedule like anything else.
- Operator IDs have a small value space. Anyone holding the salt could hash every
  possible ID and reverse the tokens. The salt is therefore a secret, and rotating it
  breaks the link between old and new tokens. Rotation is a deliberate act with that
  consequence, not routine hygiene.
- The token is 48 bits. It is for correlation inside one investigation, not a stable
  identifier to join on across systems.

## Retention

| Data | Retention | Mechanism |
| --- | --- | --- |
| Kafka raw and validated topics | 24 hours | topic `retention.ms` |
| Kafka DLQ and compliance topics | 7 days | topic `retention.ms` |
| Log index | 30 days | delete indices older than 30 days (manual in this stack) |
| Archive `raw/` and `quarantine/` | 90 days | object lifecycle rule (not configured in the local store) |
| `ops.compliance_alert` | 2 years | needed for the processing record |
| Ledger | life of the product | contains no personal data |

The two entries marked manual or not configured are the gaps between this note and the
local stack. They are listed again under known gaps.

## Access

| Role | Can read |
| --- | --- |
| `triage_ro` (analysts, MCP server) | all schemas, read-only, 8-second statement timeout |
| `grafana_ro` | all schemas, read-only |
| `provisioning` (services) | read and write |

The MCP server connects as `triage_ro` and additionally refuses anything that is not a
single read statement. An agent using it cannot alter or delete compliance records.

## When a finding appears

Operational steps are in the [PII runbook](../sop/pii-leak.md). The decision path:

```mermaid
flowchart TD
    A[Compliance alert] --> B{Clear-text value found in<br/>any store we control?}
    B -- no --> C[Record finding, notify DPO same day,<br/>ask partner to stop]
    B -- yes --> D[Escalate immediately:<br/>guardrail missed a format]
    D --> E[DPO assesses risk to data subjects]
    E --> F{Risk to rights and freedoms<br/>unlikely?}
    F -- yes --> G[Document the assessment, Art. 33.5]
    F -- no --> H[Notify supervisory authority<br/>within 72 hours of awareness, Art. 33.1]
    C --> I[Close with evidence of masking]
```

The analyst's job ends at giving the DPO accurate facts quickly: what, which field,
which site, from when to when, how many events, and proof of what was and was not stored.

## Data subject requests

We cannot look a person up by name or email because we never stored either. If a
partner forwards a request with an operator ID, the token can be recomputed from the
ID and the current salt and searched for in the archive within its retention period.
That is the only path, and it stops working across a salt rotation.

## Roles

The partner employs the technicians and decides what its station software records, so
the partner is the controller for that data. We received it without asking for it. Our
obligations are to not keep what we do not need, to tell the partner, and to be able to
show what we did.

## Known gaps

- Detection is pattern-based. A bare name ("ask Jana on L02") is not caught. This is
  the main reason contract 2.0 removes free text rather than trying to scan it better.
- Only `metadata` is scanned. Other fields are constrained by the contract's patterns
  and cannot carry free text, but a payload that fails the contract is quarantined as
  received, apart from metadata masking.
- Index and archive retention are documented but not automated in the local stack.
- EU-site events are processed by the same single-region stack as everything else. A
  real deployment would need a view on where EU-origin data is processed and stored.
