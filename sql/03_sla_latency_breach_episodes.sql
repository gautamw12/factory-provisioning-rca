WITH per_minute AS (
    SELECT date_trunc('minute', a.recorded_at) AS minute,
           a.partner_id,
           count(*) AS events,
           percentile_cont(0.95) WITHIN GROUP (
               ORDER BY extract(epoch FROM a.recorded_at - a.received_at) * 1000
           ) AS p95_ms
      FROM ledger.provisioning_audit a
     WHERE a.recorded_at >= now() - interval '6 hours'
     GROUP BY 1, 2
),
breaching AS (
    SELECT m.minute,
           m.partner_id,
           m.events,
           m.p95_ms,
           s.ledger_latency_p95_ms AS sla_ms,
           m.minute - row_number() OVER (PARTITION BY m.partner_id ORDER BY m.minute)
                      * interval '1 minute' AS episode
      FROM per_minute m
      JOIN ref.sla_contract s USING (partner_id)
     WHERE m.p95_ms > s.ledger_latency_p95_ms
)
SELECT partner_id,
       min(minute) AS breach_start,
       max(minute) + interval '1 minute' AS breach_end,
       count(*) AS minutes_in_breach,
       sum(events) AS events_affected,
       round(max(p95_ms)::numeric) AS worst_p95_ms,
       sla_ms,
       round(max(p95_ms)::numeric / sla_ms, 1) AS times_over_sla
  FROM breaching
 GROUP BY partner_id, episode, sla_ms
 ORDER BY breach_start, partner_id;
