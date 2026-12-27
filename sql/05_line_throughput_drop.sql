WITH minutes AS (
    SELECT generate_series(
               date_trunc('minute', now()) - interval '45 minutes',
               date_trunc('minute', now()) - interval '1 minute',
               interval '1 minute') AS minute
),
accepted AS (
    SELECT date_trunc('minute', received_at) AS minute,
           factory_site_id,
           line_id,
           count(*) AS events
      FROM ingest.webhook_receipt
     WHERE received_at >= date_trunc('minute', now()) - interval '45 minutes'
       AND replayed_from IS NULL
     GROUP BY 1, 2, 3
),
series AS (
    SELECT m.minute,
           l.factory_site_id,
           l.line_id,
           COALESCE(a.events, 0) AS events
      FROM minutes m
     CROSS JOIN ref.production_line l
      LEFT JOIN accepted a
             ON a.minute = m.minute
            AND a.factory_site_id = l.factory_site_id
            AND a.line_id = l.line_id
),
with_baseline AS (
    SELECT s.*,
           avg(s.events) OVER (
               PARTITION BY s.factory_site_id, s.line_id
               ORDER BY s.minute
               ROWS BETWEEN 15 PRECEDING AND 3 PRECEDING) AS baseline
      FROM series s
)
SELECT f.partner_id,
       b.factory_site_id,
       b.line_id,
       min(b.minute) AS drop_start,
       max(b.minute) AS last_low_minute,
       count(*) AS low_minutes,
       round(avg(b.baseline)) AS baseline_events_per_min,
       round(avg(b.events)) AS events_per_min_during_drop
  FROM with_baseline b
  JOIN ref.factory_site f USING (factory_site_id)
 WHERE b.baseline >= 30
   AND b.events < 0.3 * b.baseline
 GROUP BY f.partner_id, b.factory_site_id, b.line_id
HAVING count(*) >= 2
 ORDER BY drop_start;
