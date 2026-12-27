WITH samples AS (
    SELECT factory_site_id,
           sampled_at,
           value AS lag,
           lag(value) OVER w AS previous_lag,
           value - lag(value) OVER w AS delta,
           extract(epoch FROM sampled_at - lag(sampled_at) OVER w) AS seconds
      FROM ops.signal_sample
     WHERE rule = 'consumer_lag'
       AND sampled_at >= now() - interval '6 hours'
    WINDOW w AS (PARTITION BY factory_site_id ORDER BY sampled_at)
),
profile AS (
    SELECT factory_site_id,
           max(lag) AS peak_lag,
           (array_agg(sampled_at ORDER BY lag DESC, sampled_at))[1] AS peak_at,
           min(sampled_at) FILTER (WHERE lag >= 1500) AS first_over_threshold,
           max(sampled_at) FILTER (WHERE lag >= 1500) AS last_over_threshold,
           count(*) FILTER (WHERE lag >= 1500) AS samples_over_threshold,
           avg(delta / NULLIF(seconds, 0)) FILTER (WHERE delta > 0 AND lag >= 500)
               AS growth_per_second,
           avg(-delta / NULLIF(seconds, 0)) FILTER (WHERE delta < 0 AND previous_lag >= 500)
               AS drain_per_second
      FROM samples
     GROUP BY factory_site_id
)
SELECT f.partner_id,
       p.factory_site_id,
       p.peak_lag,
       p.peak_at,
       p.first_over_threshold,
       p.last_over_threshold,
       round(extract(epoch FROM p.last_over_threshold - p.first_over_threshold)::numeric / 60, 1)
           AS minutes_over_threshold,
       round(p.growth_per_second::numeric, 1) AS growth_events_per_second,
       round(p.drain_per_second::numeric, 1) AS drain_events_per_second
  FROM profile p
  JOIN ref.factory_site f USING (factory_site_id)
 ORDER BY p.peak_lag DESC;
