# Investigation queries

Saved queries for the questions that come up in every incident. All of them run as
`triage_ro` and look back from `now()`, so they can be pasted into `make psql`, piped in
from the shell, or fetched by an MCP client as `query://<name>` and passed to `run_sql`.

```
docker compose exec -T postgres psql -U triage_ro -d provisioning < sql/01_receipt_ledger_reconciliation.sql
```

| File | Question it answers | Technique |
| --- | --- | --- |
| `01_receipt_ledger_reconciliation` | Of everything the gateway accepted in the last hour, what is in the ledger, and for what is not, where did it stop? | Anti-join across three systems, `GROUPING SETS` for per-type, per-partner and overall rows |
| `02_duplicate_serial_retry_pattern` | Are duplicate bindings a client retry loop or genuine serial collisions? | Gap distribution with `percentile_cont`, share of bindings |
| `03_sla_latency_breach_episodes` | When, for how long and how badly was each partner outside its latency SLA? | Per-minute p95, then gaps-and-islands with `row_number()` to merge consecutive minutes into episodes |
| `04_dlq_error_pareto` | Which errors account for most of the DLQ? | Window `sum() OVER` for share and running share |
| `05_line_throughput_drop` | Which lines went quiet compared with their own recent rate? | `generate_series` to create the minutes that have no rows, moving-average baseline per line |
| `06_incomplete_device_records` | Which devices are missing a stage, and what is the likely reason for each? | Correlated lookups against the DLQ and the reconciliation view |
| `07_mttr_by_category` | How long do incidents of each kind take to resolve? | Mean, median and longest, share of all incidents |
| `08_pii_alerts_by_field` | What personal data arrived, in which field, from whom, and how much of their traffic carried it? | Distinct counts, correlated denominator |
| `09_first_pass_yield_by_line` | Which lines have the lowest yield, and how far are they from their site's average? | Window aggregates partitioned by site, `rank()` |
| `10_consumer_lag_profile` | How fast did lag build and drain per site? | `lag()` over monitor samples to derive rates |

## Reading the reconciliation output

`audit_committed_but_absent` is the column to look at first. A non-zero value means
the ledger writer believes it committed an event that the device record does not show.
`never_reached_ledger` means the event was lost before the ledger writer. Both count
towards `unexplained_pct`; DLQ and duplicate rows do not, because they have a reason.

## Notes

- Windows are deliberately short so the queries stay fast on a laptop. Widen the
  `interval` literals for a longer look.
- `01` and `06` leave out the most recent two minutes so that events still on their way
  through Kafka are not reported as gaps.
- `05` needs about 15 minutes of normal traffic before a drop to have a baseline.
