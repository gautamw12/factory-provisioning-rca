# Triage: the first 15 minutes

Use this for any incident ticket before opening the specific runbook. The aim is to
know who is affected, since when, and whether it is their side or ours, before
touching anything.

## 0 to 3 minutes: read the ticket

```
cli/faultctl.sh list                      # drills only: is a fault switched on?
docker compose exec -T postgres psql -U triage_ro -d provisioning -c \
  "SELECT incident_id, severity, category, title, opened_at FROM ops.incident_ticket WHERE status = 'OPEN' ORDER BY opened_at"
```

From an MCP client: `list_incidents`, then `get_incident` for the one you are taking.

Write down the incident id, category, scope and opened time. Everything after this is
measured against that time.

## 3 to 8 minutes: scope

Answer three questions with numbers.

| Question | Where to look |
| --- | --- |
| One partner, one site, one line, or everyone? | `error_breakdown` grouped by `partner_id`, then `line_id`; `cli/error-bursts.sh` |
| Since when? | `first_seen` in `dlq_summary` or `error_breakdown`; the first bar on the ops dashboard |
| How many devices? | `sql/06_incomplete_device_records.sql`, `sla_status` |

One partner or one line points at the partner. Every partner at once points at us.
That single observation decides who you call.

## 8 to 12 minutes: one hypothesis, two sources

Pick the most likely cause from the runbook for the category and confirm it in a
system other than the one that raised the alert.

| Alert came from | Confirm in |
| --- | --- |
| Log index (auth burst) | Receipts per line in SQL: `sql/05_line_throughput_drop.sql` |
| DLQ count in SQL | The message itself: `cli/dlq-peek.sh`, then `cli/check-contract.sh` |
| Kafka lag | Ledger latency in SQL: `sql/03_sla_latency_breach_episodes.sql` |
| Reconciliation SQL | One event end to end: `cli/trace.sh <trace_id>` |

If the second source disagrees, say so in the ticket and go back to scope. Do not
carry on with a cause that only one source supports.

## 12 to 15 minutes: first update

Post the first update even if the cause is not confirmed. Use the templates in
[incident-communications.md](incident-communications.md). State what is affected,
since when, what is not affected, and when the next update is due.

## Runbooks by category

| Category | Runbook |
| --- | --- |
| `duplicate_serial` | [duplicate-serial.md](duplicate-serial.md) |
| `auth_failure_burst` | [expired-partner-credential.md](expired-partner-credential.md) |
| `dlq_spike` | [schema-drift-dlq.md](schema-drift-dlq.md) |
| `consumer_lag` | [consumer-lag.md](consumer-lag.md) |
| `pii_leak` | [pii-leak.md](pii-leak.md) |
| `reconciliation_gap` | [ledger-reconciliation-gap.md](ledger-reconciliation-gap.md) |

## Things not to do in the first 15 minutes

- Restart a consumer because lag is high. Lag is a symptom; a restart adds a rebalance.
- Replay the DLQ before the cause is fixed. The events will fail again and the
  quarantine gets harder to read.
- Tell a partner it is their fault before you have one trace id that shows it.
