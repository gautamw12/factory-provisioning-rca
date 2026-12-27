# Ledger writer lagging on a site

Category `consumer_lag`. Opens when the `ledger-writer` group is 1,500 or more
messages behind on a partition of `device.provisioning.validated`.

Each factory site has its own partition, and the ledger writer runs one worker per
partition, so lag on one site does not hold up the others. Events are not lost while
they wait; they are late. The business effect is the latency SLA.

## Checks

1. One site or all of them.

   ```
   cli/consumer-lag.sh
   ```

   | Picture | Meaning |
   | --- | --- |
   | One partition lagging, others near zero | Something specific to that site: more input, or slower writes for its rows |
   | Every partition lagging | Ledger writer down, or the database is slow for everyone |
   | Lag flat, not growing | Writer keeping pace again; it is draining |

2. Is the writer alive and committing.

   ```
   docker compose ps ledger-writer
   cli/tail-errors.sh --since 10m ledger-writer
   ```

   `ledger_write_failed` lines mean the database refused or dropped connections.

3. Input rate for the site. A production ramp doubles the events without anything
   being wrong on our side. Ops dashboard, "Accepted webhooks per minute by site", or:

   ```sql
   SELECT date_trunc('minute', received_at) AS minute, count(*)
     FROM ingest.webhook_receipt
    WHERE factory_site_id = '<site>' AND received_at > now() - interval '20 minutes'
    GROUP BY 1 ORDER BY 1;
   ```

4. Write time. Long-running transactions from the writer point at the database.

   ```sql
   SELECT pid, state, now() - xact_start AS open_for, left(query, 70) AS query
     FROM pg_stat_activity
    WHERE datname = 'provisioning' AND state <> 'idle'
    ORDER BY xact_start;
   ```

5. Effect on the SLA: `sql/03_sla_latency_breach_episodes.sql` and `sla_status`.

## Decide

| Finding | Action |
| --- | --- |
| Input up, writes normal | Capacity. Tell the partner's ops lead latency is degraded during the ramp; raise with engineering whether the site needs a second partition. |
| Writes slow for one site | Database or data problem for that site's rows. Engineering. |
| Writer restarting | Read its last error before anything else. |

## What not to do

- Do not reset or skip offsets to "clear" the lag. That turns late events into missing
  events and opens a reconciliation incident.
- Do not restart the writer while it is making progress. The rebalance pauses every site.

## Verify

Lag falls steadily once the cause is removed. `sql/10_consumer_lag_profile.sql` gives
the drain rate; divide the remaining lag by it for an estimate to put in the update.
After it reaches zero, run `cli/reconcile.sh 30` and confirm nothing is `MISSING`.

## Close-out

Record peak lag, minutes over threshold, minutes the partner was outside the latency
SLA, and the cause. If it was a ramp, ask the partner integration lead for the ramp
calendar so the next one is expected.
