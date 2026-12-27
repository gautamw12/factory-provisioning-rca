WITH errors AS (
    SELECT partner_id,
           error_code,
           split_part(error_detail, ';', 1) AS first_violation,
           count(*) AS events,
           count(DISTINCT device_serial) AS devices,
           count(*) FILTER (WHERE replayed_at IS NULL) AS awaiting_replay,
           min(failed_at) AS first_seen,
           max(failed_at) AS last_seen
      FROM ingest.dlq_event
     WHERE failed_at >= now() - interval '24 hours'
     GROUP BY partner_id, error_code, split_part(error_detail, ';', 1)
)
SELECT partner_id,
       error_code,
       first_violation,
       events,
       devices,
       awaiting_replay,
       round(100.0 * events / sum(events) OVER (), 1) AS pct_of_dlq,
       round(100.0 * sum(events) OVER (ORDER BY events DESC, partner_id, first_violation)
             / sum(events) OVER (), 1) AS cumulative_pct,
       first_seen,
       last_seen,
       round(extract(epoch FROM last_seen - first_seen)::numeric / 60, 1) AS span_minutes
  FROM errors
 ORDER BY events DESC, partner_id, first_violation;
