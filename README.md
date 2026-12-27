# Factory provisioning telemetry and incident RCA

A simulated device-provisioning platform for contract manufacturers, built to practise
the support analyst's job on it: find out what broke, prove it from more than one
source, fix the data, and write it up.

Five fictional manufacturing partners (two in EMEA, two in APAC, one in the US) post
webhooks as devices move down their lines: serial bound, firmware verified, device
activated. The events pass through a gateway, Kafka topics, a contract validator and a
ledger writer into PostgreSQL, with payloads archived to object storage and logs
indexed in Elasticsearch. Six production failure modes can be switched on and off. A
monitor turns their symptoms into incident tickets, and a read-only MCP server gives an
analyst or an agent the tools to investigate them.

Everything here is simulated. No real partner, device or person is involved.

## What to look at

| If you care about | Start here |
| --- | --- |
| SQL | [`sql/`](sql/README.md): ten investigation queries, and the reconciliation view in [`db/init/02_reporting.sql`](db/init/02_reporting.sql) |
| Root-cause analysis | [`docs/sop/`](docs/sop/) runbooks and the [postmortem template](docs/postmortems/TEMPLATE.md) |
| SOPs and process | [`docs/sop/`](docs/sop/): a first-15-minutes guide, one runbook per failure mode, replay procedure, communication templates |
| Requirements and UAT | [BRD for contract 2.0](docs/brd/partner-api-v2.md), [UAT plan](docs/uat/uat-plan.md), [cases as data](docs/uat/cases.yaml), [run record](docs/uat/run-record.md) |
| GDPR | [Personal data handling note](docs/governance/gdpr-data-handling.md) and [`src/provisioning/pii.py`](src/provisioning/pii.py) |
| MCP and agent workflows | [`src/triage_mcp/`](src/triage_mcp/server.py) |
| Linux command line | [`cli/`](cli/): `jq`, `awk`, `grep`, `curl`, `kcat` and `rpk` scripts |
| Kafka, Elasticsearch, object storage | [Architecture](docs/architecture.md) |
| Dashboards and reporting | [`dashboards/grafana/`](dashboards/grafana/), Excel workbook from [`sla_report.py`](src/provisioning/sla_report.py) |

## Architecture

```mermaid
flowchart LR
    SIM[Partner simulator] --> GW[Gateway]
    GW --> RAW[(raw topic)]
    RAW --> VAL[Validator]
    VAL --> OK[(validated topic)]
    VAL --> DLQ[(DLQ)]
    OK --> LW[Ledger writer] --> PG[(PostgreSQL)]
    RAW --> AR[Archiver] --> S3[(Object storage)]
    DLQ --> AR
    GW -. logs .-> ES[(Elasticsearch)]
    MON[Monitor] --> PG
    PG --> GRAF[Grafana]
    PG & ES & DLQ --> MCP[MCP triage server]
```

Topics are partitioned one factory site per partition, so lag on a partition is lag at
a factory. Full description, delivery guarantees and trade-offs are in
[docs/architecture.md](docs/architecture.md); tables and definitions in
[docs/data-dictionary.md](docs/data-dictionary.md).

| Layer | Technology |
| --- | --- |
| Partner simulator, fault controller | Python, asyncio, FastAPI, httpx |
| Streaming | Redpanda (Kafka API), aiokafka |
| Operational store | PostgreSQL 16 |
| Log search | Elasticsearch 9 |
| Payload archive | S3 API on SeaweedFS, boto3 |
| Investigation server | MCP Python SDK v2 (`MCPServer`), stdio and Streamable HTTP |
| Shell tooling | Bash, jq, awk, grep, curl, kcat, rpk |
| Reporting | Grafana (provisioned), Excel via openpyxl |

## Run it

Needs Docker with Compose and about 3 GB of free memory. `jq` and `curl` on the host
for the shell tools. Python 3.12+ only if you want to run the tests or the MCP server
outside Docker.

```
make up
```

The first start pulls images and builds one application image. After about a minute:

| | |
| --- | --- |
| Grafana | http://localhost:3000 (no login needed to view) |
| Fault controller | http://localhost:8090/faults |
| Gateway | http://localhost:8080 |
| MCP server | http://localhost:8765/mcp |
| Elasticsearch | http://localhost:9200 |
| PostgreSQL | `make psql` |

The simulator starts sending about 100 events a second straight away. Set `SIM_RATE=5`
in `.env` for roughly 500. The database grows by about 450 MB an hour at the default
rate, so this is meant for sessions, not for leaving on overnight. `make clean`
removes all data.

## The six failure modes

```
cli/faultctl.sh list
cli/faultctl.sh enable schema_drift
cli/faultctl.sh disable schema_drift
cli/drill.sh expired_credential 150
```

| Fault | What happens | What it looks like | Detected by | Runbook |
| --- | --- | --- | --- | --- |
| `duplicate_serial` | A partner client re-binds a serial after a timeout with a new `event_id` and no `Idempotency-Key` | Duplicate rejections from one partner, all about three seconds after the original | Ledger audit | [duplicate-serial](docs/sop/duplicate-serial.md) |
| `expired_credential` | One line's credential expires mid-shift | 401 and some 403 from one line; the line's throughput drops to zero | Log index | [expired-partner-credential](docs/sop/expired-partner-credential.md) |
| `schema_drift` | A partner renames `firmware_hash` to `fw_sha256` without changing the declared version | Gateway keeps returning 200; every firmware event from the partner goes to the DLQ | DLQ index | [schema-drift-dlq](docs/sop/schema-drift-dlq.md) |
| `consumer_lag` | Ledger writes for one APAC site slow down while that site ramps | Lag on one partition, latency SLA breach for one partner, other sites healthy | Kafka offsets | [consumer-lag](docs/sop/consumer-lag.md) |
| `pii_leak` | An EU partner's stations write technician emails and operator IDs into free text | Values masked at the gateway; compliance alerts for one partner | Compliance alerts | [pii-leak](docs/sop/pii-leak.md) |
| `recon_drift` | 0.8% of activations are accepted with 200 and audited as committed, but the device write is rolled back | No errors anywhere. Only a receipts-against-ledger reconciliation shows it | Reconciliation SQL | [ledger-reconciliation-gap](docs/sop/ledger-reconciliation-gap.md) |

Which device is affected is a function of its serial or event id, so a fault behaves
the same way every time it is switched on. Parameters are in
[`config/faults.yaml`](config/faults.yaml).

## Investigating

Three routes to the same evidence.

### Through MCP

The triage server exposes read-only tools, resources and prompts.

| Tools | |
| --- | --- |
| `list_incidents`, `get_incident` | Tickets with scope, signal history and the runbook to read |
| `run_sql` | One read statement against the operational database |
| `search_logs`, `error_breakdown`, `trace_event` | Log index: full text, grouped counts, one request end to end |
| `dlq_summary`, `dlq_sample` | Dead letters from SQL and straight from the topic |
| `consumer_lag` | Per-partition lag with the factory site |
| `reconcile_ledger`, `sla_status` | Cross-system reconciliation and SLA position |

Resources: `runbook://{slug}`, `query://{name}`, `schema://tables`,
`contract://provisioning-event/{version}`, `partners://registry`.
Prompts: `triage_incident`, `draft_rca`, `stakeholder_update`.

The repository's `.mcp.json` points MCP clients that read it at the running container.
For a stdio client:

```json
{
  "mcpServers": {
    "provisioning-triage": {
      "command": "python",
      "args": ["-m", "triage_mcp"],
      "cwd": "/path/to/factory-provisioning-rca"
    }
  }
}
```

`make inspect` opens the MCP Inspector against it. The server connects to PostgreSQL
as a role that can only read, rejects anything but a single read statement before it
reaches the database, never commits Kafka offsets, and has no tool that changes state.

### From the shell

| Script | Does |
| --- | --- |
| `cli/tail-errors.sh` | Warnings and errors from container logs as one row per event |
| `cli/error-bursts.sh` | Rejected webhooks bucketed per minute, partner, line and status |
| `cli/trace.sh <trace_id>` | One request across container logs, the log index and three tables |
| `cli/es-search.sh '<query>'` | Lucene query against the log index with curl |
| `cli/consumer-lag.sh` | `rpk` group lag joined to factory sites; exit code 1 over threshold |
| `cli/dlq-peek.sh` | Newest DLQ messages with error headers, via `kcat` |
| `cli/check-contract.sh` | Checks a payload against the JSON Schema contract using only `jq` |
| `cli/reconcile.sh` | Receipts against ledger per partner |
| `cli/archive.sh` | Lists and prints archived payload objects |
| `cli/replay.sh` | Re-publishes quarantined or unreconciled events after a fix |
| `cli/faultctl.sh`, `cli/drill.sh` | Fault toggles |

Every script prints usage with `-h`.

### In SQL

`make psql`, then anything in [`sql/`](sql/README.md).

## Dashboards and reports

Grafana is provisioned from the repository with two dashboards: SLA and MTTR for
leadership, and pipeline operations for the team on shift.

`make report` writes an Excel workbook (summary with chart, SLA by partner, incidents,
reconciliation, dead letters, yield by line, compliance alerts) for the last 24 hours.
The dashboard, the workbook and the MCP `sla_status` tool all call the same SQL
function, `reporting.partner_sla`, so they cannot disagree about what the SLA is.

## Contract 2.0

Three of the six failure modes exist because contract 1.0 allows them. The
[BRD](docs/brd/partner-api-v2.md) turns that into eleven requirements for a 2.0
contract: a renamed digest field, a mandatory idempotency key, no free text, and
per-partner enablement with rollback. The UAT cases are data
([cases.yaml](docs/uat/cases.yaml)) executed by pytest against the real validator and
gateway, with a check that every requirement has a case.

## Tests

```
pip install -e ".[dev]"
make test        # unit and UAT, no infrastructure needed
make lint
make e2e         # needs the stack running; switches each fault on and waits for its incident
```

## Layout

```
cli/                 shell diagnostics
config/              partner registry, fault catalogue, detection rules
contracts/           JSON Schema for webhook contract 1.0 and 2.0
dashboards/grafana/  provisioned datasource and dashboards
db/init/             schema, reporting views, read-only roles
docs/                architecture, data dictionary, SOPs, postmortems, BRD, UAT, GDPR
sql/                 saved investigation queries
src/provisioning/    gateway, validator, ledger writer, archiver, indexer, monitor, replay, report
src/simulator/       partner fleet and fault controller
src/triage_mcp/      MCP server
tests/               unit, UAT and end-to-end suites
```

## What this is not

- Not production infrastructure: one broker, one database, no replication, development
  credentials in the repository.
- Not a load test. The default rate is chosen so the whole stack runs on a laptop.
- Not a model of any real manufacturer's systems. Partner names, serial formats and
  contracts are invented.
