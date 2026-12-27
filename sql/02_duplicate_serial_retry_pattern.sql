WITH attempts AS (
    SELECT partner_id,
           factory_site_id,
           line_id,
           has_idempotency_key,
           retry_attempt,
           seconds_after_original,
           recorded_at
      FROM reporting.duplicate_serial_attempt
     WHERE recorded_at >= now() - interval '60 minutes'
),
bindings AS (
    SELECT partner_id, count(*) AS bindings
      FROM ledger.provisioning_audit
     WHERE event_type = 'serial.bound'
       AND recorded_at >= now() - interval '60 minutes'
     GROUP BY partner_id
)
SELECT a.partner_id,
       a.factory_site_id,
       count(*) AS duplicate_bindings,
       round(100.0 * count(*) / b.bindings, 2) AS pct_of_bindings,
       count(*) FILTER (WHERE NOT a.has_idempotency_key) AS without_idempotency_key,
       count(*) FILTER (WHERE a.retry_attempt > 0) AS marked_as_retry,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY a.seconds_after_original)::numeric, 2)
           AS median_gap_seconds,
       min(a.seconds_after_original) AS min_gap_seconds,
       max(a.seconds_after_original) AS max_gap_seconds,
       count(DISTINCT a.line_id) AS lines_affected,
       min(a.recorded_at) AS first_seen,
       max(a.recorded_at) AS last_seen
  FROM attempts a
  JOIN bindings b USING (partner_id)
 GROUP BY a.partner_id, a.factory_site_id, b.bindings
 ORDER BY duplicate_bindings DESC;
