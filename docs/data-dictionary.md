# Data dictionary

PostgreSQL database `provisioning`. Five schemas, one per concern. Analysts connect as
`triage_ro`, which can only read.

## ref: reference data

Loaded from `config/partners.yaml` by `python -m provisioning.seed`.

| Table | Grain | Notes |
| --- | --- | --- |
| `ref.partner` | one row per manufacturing partner | `region` is EMEA, APAC or US. `accepted_schema_versions` lists the contract versions enabled in the registry. |
| `ref.factory_site` | one row per factory site | `kafka_partition` is the site's partition on the provisioning topics. `gdpr_scope` marks EU sites. |
| `ref.production_line` | one row per line at a site | `model_code` is the product built on the line. |
| `ref.sla_contract` | one row per partner | p95 gateway-to-ledger latency in ms, minimum success rate, maximum DLQ rate, support tier. |

## ingest: what the gateway accepted

Written by the archiver from the raw and DLQ topics. Unvalidated data, so most columns
are nullable.

### ingest.webhook_receipt

One row per message on `device.provisioning.raw`, which means one row per request the
gateway answered with 200.

| Column | Meaning |
| --- | --- |
| `kafka_partition`, `kafka_offset` | Position on the raw topic. Primary key. |
| `event_id` | Partner's event id, null if it was not a UUID |
| `trace_id` | Assigned by the gateway, unique per request |
| `partner_id` | From the credential, not from the payload |
| `factory_site_id`, `line_id`, `device_serial`, `event_type`, `schema_version` | As sent |
| `idempotency_key` | Header value, null if the partner did not send one |
| `retry_attempt` | `metadata.retry_attempt` if present |
| `pii_redactions` | Number of personal data values masked in this payload |
| `replayed_from` | Set when the message was published by the replay tool: `dlq:<p>:<o>` or `recon:<p>:<o>` |
| `received_at` | Gateway receive time. All latency is measured from here. |
| `archive_object` | Object storage key holding the payload |

Requests rejected with 401, 403 or 400 never reach the raw topic and have no receipt.
They exist only in the log index.

### ingest.dlq_event

One row per message on `device.provisioning.dlq`.

| Column | Meaning |
| --- | --- |
| `kafka_partition`, `kafka_offset` | Position on the DLQ topic. Primary key. |
| `trace_id` | Same trace as the receipt |
| `error_code` | `SCHEMA_VIOLATION`, `UNSUPPORTED_SCHEMA_VERSION` or `PARTNER_MISMATCH` |
| `error_detail` | Up to three violations, separated by `;` |
| `failed_at` | When the validator rejected it |
| `quarantine_object` | Object storage key holding the rejected payload |
| `replayed_at` | Set by the replay tool; null means still waiting |

## ledger: the system of record

### ledger.device_provisioning

One row per device serial.

| Column | Meaning |
| --- | --- |
| `device_serial` | Primary key |
| `partner_id`, `factory_site_id`, `line_id` | Where it was built |
| `model_code`, `build_stage`, `bound_at`, `bound_event_id` | From `serial.bound` |
| `firmware_version`, `firmware_hash`, `firmware_result`, `firmware_verified_at`, `firmware_event_id` | From `firmware.verified`. `firmware_hash` holds the digest whichever contract version carried it. |
| `network_credential_id`, `activation_result`, `activated_at`, `activation_event_id` | From `device.activated` |
| `status` | Generated: `BOUND`, `FIRMWARE_VERIFIED`, `ACTIVATED`, or `ACTIVATED_INCOMPLETE` when an activation is present but an earlier stage is not |
| `created_at`, `updated_at` | Ledger write times |

`*_at` stage columns are partner timestamps (`occurred_at`). Use `created_at` for
"when did we record it".

### ledger.provisioning_audit

One row per event the ledger writer processed.

| Column | Meaning |
| --- | --- |
| `event_id` | Unique |
| `outcome` | `COMMITTED`, `DUPLICATE_SERIAL` (a second binding for a bound serial under a new event id) or `DUPLICATE_STAGE` (same for firmware or activation) |
| `replay_count` | Times the same `event_id` was delivered again |
| `idempotency_key`, `retry_attempt` | As received |
| `occurred_at` | Partner time |
| `received_at` | Gateway time |
| `recorded_at` | Ledger commit time. `recorded_at - received_at` is the latency the SLA measures. |

## ops: detection and compliance

| Table | Grain | Notes |
| --- | --- | --- |
| `ops.incident_ticket` | one row per incident | `category` is the detection rule. `scope` (jsonb) and `scope_key` say what it covers. One open incident per category and scope. `root_cause` and `resolution_notes` are for the analyst. |
| `ops.incident_event` | timeline entries | `OPENED`, `RESOLVED`, and `NOTE` for manual entries |
| `ops.signal_sample` | one row per rule, scope and 15-second sample | The raw signal behind every incident; feeds the dashboards |
| `ops.compliance_alert` | one row per request, field and PII type | Never contains the value. `gdpr_scope` copies the site flag at detection time. |

## reporting: read models

| Object | Use |
| --- | --- |
| `reporting.receipt_reconciliation` | Every receipt with a `recon_status`. Always filter on `received_at`. Statuses are defined in the reconciliation runbook. |
| `reporting.partner_sla(from, to)` | One row per partner for a period: counts by outcome, success rate, DLQ rate, p95 latency, contracted limits and a breach flag. The dashboard, the MCP tool and the Excel report all call this, so the SLA arithmetic exists once. |
| `reporting.ledger_latency_minute` | p50, p95 and max latency per partner, site and minute |
| `reporting.incident_summary` | Incidents with duration in minutes |
| `reporting.line_yield_hourly` | Devices started, firmware failures, activations and first-pass yield per line and hour |
| `reporting.duplicate_serial_attempt` | Each duplicate binding next to the original, with the gap in seconds |

### Definitions

| Term | Definition |
| --- | --- |
| Success rate | Receipts with status `IN_LEDGER` divided by receipts that are not `IN_FLIGHT` |
| DLQ rate | Receipts with status `DLQ` over the same denominator |
| Ledger latency | `recorded_at - received_at` on the audit row |
| First-pass yield | Devices with status `ACTIVATED` over devices started, by ledger `created_at` |
| MTTR | Mean of `resolved_at - opened_at` over resolved incidents |

## Object storage

Bucket `provisioning-archive`.

```
raw/dt=2026-12-27/region=EMEA/partner_id=emea-halden/p0-000000012345.jsonl.gz
quarantine/dt=2026-12-27/region=APAC/partner_id=apac-pearldelta/p2-000000000456.jsonl.gz
```

Each line is `{"partition", "offset", "headers", "payload"}`. `dt` is the gateway
receive date in UTC. The file name carries the partition and the first offset in the file.

## Log index

Elasticsearch indices `provisioning-logs-YYYY.MM.DD`. Common fields: `ts`, `level`,
`service`, `event`, `trace_id`, `partner_id`, `factory_site_id`, `line_id`,
`device_serial`, `event_id`. `message` and `error_detail` are analysed text; everything
else is a keyword.

| Event | Service | Meaning |
| --- | --- | --- |
| `webhook_accepted` | gateway | 200 returned, with partition and offset |
| `webhook_rejected` | gateway | 4xx returned, with `http_status` and `error_code` |
| `pii_redacted` | gateway | Personal data masked, with types and fields |
| `routed_to_dlq` | validator | Contract check failed |
| `duplicate_rejected` | ledger-writer | Duplicate binding or stage |
| `stage_repaired_on_replay` | ledger-writer | A replay filled in a missing device write |
| `ledger_write_failed` | ledger-writer | Database error, batch will be retried |
| `incident_opened`, `incident_resolved` | monitor | Incident lifecycle |
