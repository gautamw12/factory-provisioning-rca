WITH resolved AS (
    SELECT category,
           severity,
           partner_id,
           extract(epoch FROM resolved_at - opened_at) / 60 AS minutes_to_resolve
      FROM ops.incident_ticket
     WHERE status = 'RESOLVED'
       AND opened_at >= now() - interval '7 days'
),
open_now AS (
    SELECT category, count(*) AS still_open
      FROM ops.incident_ticket
     WHERE status = 'OPEN'
     GROUP BY category
)
SELECT r.category,
       min(r.severity) AS highest_severity,
       count(*) AS incidents_resolved,
       COALESCE(o.still_open, 0) AS still_open,
       count(DISTINCT r.partner_id) AS partners_affected,
       round(avg(r.minutes_to_resolve)::numeric, 1) AS mttr_minutes,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY r.minutes_to_resolve)::numeric, 1)
           AS median_minutes,
       round(max(r.minutes_to_resolve)::numeric, 1) AS longest_minutes,
       round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct_of_incidents
  FROM resolved r
  LEFT JOIN open_now o USING (category)
 GROUP BY r.category, o.still_open
 ORDER BY mttr_minutes DESC;
