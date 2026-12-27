# Architecture

## Flow

```mermaid
flowchart LR
    subgraph Partners
        SIM[Partner simulator<br/>5 partners, 14 lines]
    end

    SIM -- "POST /v1/webhooks/provisioning<br/>Bearer credential per line" --> GW[Gateway<br/>auth, scope, PII mask]

    GW -- 200 OK --> SIM
    GW --> RAW[(device.provisioning.raw)]
    GW --> CA[(compliance.alerts)]

    RAW --> VAL[Validator<br/>contract 1.0 / 2.0]
    VAL --> OK[(device.provisioning.validated)]
    VAL --> DLQ[(device.provisioning.dlq)]

    OK --> LW[Ledger writer<br/>one worker per partition]
    CA --> LW
    LW --> PG[(PostgreSQL<br/>ledger, ops)]

    RAW --> AR[Archiver]
    DLQ --> AR
    AR --> S3[(Object storage<br/>raw/ and quarantine/)]
    AR --> PG

    GW -. logs .-> LOGS[(platform.logs)]
    VAL -. logs .-> LOGS
    LW -. logs .-> LOGS
    LOGS --> IDX[Log indexer] --> ES[(Elasticsearch)]

    MON[Monitor<br/>six detection rules] --> PG
    ES --> MON
    PG --> MON

    PG --> GRAF[Grafana]
    PG --> MCP[MCP triage server]
    ES --> MCP
    DLQ --> MCP
    MCP --> AGENT[MCP client<br/>analyst or agent]

    FC[Fault controller] -. toggles .-> SIM
    FC -. toggles .-> LW
```

## Components

| Component | Module | Reads | Writes |
| --- | --- | --- | --- |
| Partner simulator and fault controller | `simulator.app` | fault state | HTTP to gateway |
| Gateway | `provisioning.gateway` | partner registry | raw topic, compliance topic, logs |
| Validator | `provisioning.validator` | raw topic, contracts | validated topic, DLQ, logs |
| Ledger writer | `provisioning.ledger` | validated topic, compliance topic | `ledger.*`, `ops.compliance_alert` |
| Archiver | `provisioning.archiver` | raw topic, DLQ | object storage, `ingest.*` |
| Log indexer | `provisioning.log_indexer` | logs topic | Elasticsearch |
| Monitor | `provisioning.monitor` | Postgres, Elasticsearch, Kafka offsets | `ops.incident_ticket`, `ops.signal_sample` |
| Replay | `provisioning.replay` | `ingest.*`, object storage | raw topic |
| MCP triage server | `triage_mcp` | Postgres (read-only role), Elasticsearch, Kafka | nothing |

All Python services share one image. Each is a separate container so that one can be
slow or down while the others keep going, which is what several of the faults depend on.

## Topics

| Topic | Partitions | Key | Retention | Purpose |
| --- | --- | --- | --- | --- |
| `device.provisioning.raw` | 6 | `factory_site_id` | 24 h | Everything the gateway accepted, after PII masking |
| `device.provisioning.validated` | 6 | `factory_site_id` | 24 h | Events that passed the contract, in canonical form |
| `device.provisioning.dlq` | 6 | `factory_site_id` | 7 d | Rejected events with error headers |
| `compliance.alerts` | 1 | none | 7 d | One message per request that had personal data masked |
| `platform.logs` | 3 | none | 6 h | Structured service logs on their way to the index |

The gateway assigns the partition explicitly from the partner registry, one partition
per site, rather than hashing the key. With five sites and six partitions a hash puts
two sites on one partition about as often as not, and then a slow site drags a healthy
one with it. An explicit map also means a partition number in a lag report can be read
as a factory.

Gateway metadata travels in Kafka headers (`trace_id`, `received_at`, `partner_id`,
`idempotency_key`, `pii_redactions`), so the message value stays the partner's payload.
The validator adds `error_code`, `error_detail` and `failed_at` on the way to the DLQ.

## Device lifecycle and the ledger

A device produces three events, each from a different station:

1. `serial.bound`: serial number tied to a model at the binding station
2. `firmware.verified`: firmware version and digest checked
3. `device.activated`: network credential issued and device activated

`ledger.device_provisioning` has one row per serial. Each event fills its own columns
and records its `event_id` (`bound_event_id`, `firmware_event_id`,
`activation_event_id`). `status` is a generated column derived from which of the three
are present.

The writes are order-tolerant upserts. If the firmware event is dead-lettered and the
activation still arrives, the row becomes `ACTIVATED_INCOMPLETE` rather than the
activation being refused, and replaying the firmware event later completes it. The
alternative, a strict state machine, would turn every upstream fault into a second
fault in the ledger and make replay order-dependent.

`ledger.provisioning_audit` has one row per event the ledger writer handled, with its
outcome. It is written in the same transaction as the device row.

## Delivery guarantees

Every consumer commits offsets after its side effects, so delivery is at least once
and every sink has to tolerate repeats.

| Sink | How repeats are absorbed |
| --- | --- |
| Ledger audit | Unique on `event_id`; a repeat increments `replay_count` |
| Ledger device row | Each stage is written only if its `*_event_id` is still null |
| Receipt and DLQ index | Primary key is the Kafka partition and offset |
| Compliance alerts | Unique on trace, field and type |
| Archive objects | Named by partition and first offset; a repeat overwrites the same key |
| Log index | Not deduplicated; a repeat after a crash can double a few log lines |

This is also what makes replay safe: re-publishing an event that is already recorded
changes nothing, and re-publishing one whose device write was lost repairs it.

## Backpressure in the ledger writer

The writer polls all assigned partitions but hands each partition's batches to its own
worker with its own database connection. When a worker falls two batches behind, that
partition is paused on the consumer and resumed when its queue is empty. Offsets are
committed per partition after each batch.

The result is that a slow site accumulates lag on its own partition while the other
sites stay at zero, which is the behaviour the `consumer_lag` fault demonstrates.

## Detection

The monitor evaluates six rules every 15 seconds (`config/detection_rules.yaml`). Each
rule returns a value per scope. Values are stored in `ops.signal_sample` for the
dashboards. A value at or above its threshold opens an incident for that scope or
updates the open one; an incident resolves when its signal has been below threshold
for 90 seconds.

| Rule | Source | Scope |
| --- | --- | --- |
| `duplicate_serial` | ledger audit | partner, site |
| `auth_failure_burst` | log index | partner, site, line |
| `dlq_spike` | DLQ index | partner, error code |
| `consumer_lag` | Kafka group offsets | site |
| `pii_leak` | compliance alerts | partner, site |
| `reconciliation_gap` | receipts against ledger | partner |

## Where the faults are injected

| Fault | Injected in | Why there |
| --- | --- | --- |
| `duplicate_serial` | simulator | The cause is partner client behaviour |
| `expired_credential` | simulator | The credential is the partner's; the gateway only enforces it |
| `schema_drift` | simulator | A partner-side software change |
| `pii_leak` | simulator | Partner station software filling a free-text field |
| `consumer_lag` | simulator and ledger writer | Input ramps for one site while its writes slow down |
| `recon_drift` | ledger writer | A defect in our own write path |

The platform-side hooks live in `provisioning/chaos.py` and do nothing unless the fault
controller reports the fault as enabled. Fault selection is a pure function of the
device serial or event id, so the same device always takes the same path.

## Decisions and trade-offs

| Decision | Alternative | Reason |
| --- | --- | --- |
| Contract checks in a validator behind the gateway | Reject at the gateway with 422 | Partners get a fast 200 and we keep the rejected payload for diagnosis and replay. Cost: a partner does not learn about a contract error synchronously, which is why DLQ alerting matters. |
| PII masking at the gateway | Mask in the validator or at indexing time | Nothing downstream, including the raw archive, ever holds the clear value. Cost: the "raw" archive is not byte-identical to what the partner sent when a value was masked; the receipt records how many redactions were made. |
| Logs through Kafka to the index | A log shipper tailing container output | One less moving part to configure per platform, and logs survive an index outage for six hours. Container stdout still carries the same lines for `docker logs` and the shell tools. |
| One ledger row per device | One row per event | Yield and completeness are one-table questions. The audit table keeps the per-event history. |
| Incidents resolve automatically | Manual resolution | Gives a consistent MTTR for drills. The runbooks still require evidence before a ticket is closed. |
| Redpanda, single node | Apache Kafka | Same protocol and tooling (`kcat`, consumer groups, offsets) in one small container. |
| SeaweedFS for S3 | MinIO | MinIO stopped publishing community images in 2025. The archiver only uses the S3 API through boto3, so any S3 endpoint works. |

## Limits

- Single broker, single database, no replication. Nothing here is about high availability.
- Partner secrets are in `config/partners.yaml` for convenience. A real deployment
  would issue credentials from an identity service and never hold partner secrets in a repo.
- The reconciliation's in-flight test depends on newer events arriving for a site
  (see the reconciliation runbook).
- The monitor is one process and its thresholds are static.
