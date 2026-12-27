WITH line_totals AS (
    SELECT d.partner_id,
           d.factory_site_id,
           d.line_id,
           count(*) AS devices_started,
           count(*) FILTER (WHERE d.firmware_result = 'FAIL') AS firmware_failed,
           count(*) FILTER (WHERE d.status = 'ACTIVATED') AS activated,
           percentile_cont(0.5) WITHIN GROUP (
               ORDER BY extract(epoch FROM d.activated_at - d.bound_at)
           ) FILTER (WHERE d.status = 'ACTIVATED') AS median_cycle_seconds
      FROM ledger.device_provisioning d
     WHERE d.created_at >= now() - interval '60 minutes'
       AND d.created_at < now() - interval '2 minutes'
     GROUP BY d.partner_id, d.factory_site_id, d.line_id
),
scored AS (
    SELECT t.*,
           100.0 * t.activated / t.devices_started AS yield_pct,
           100.0 * sum(t.activated) OVER (PARTITION BY t.factory_site_id)
               / sum(t.devices_started) OVER (PARTITION BY t.factory_site_id) AS site_yield_pct
      FROM line_totals t
)
SELECT partner_id,
       factory_site_id,
       line_id,
       devices_started,
       activated,
       firmware_failed,
       round(yield_pct, 2) AS first_pass_yield_pct,
       round(site_yield_pct, 2) AS site_yield_pct,
       round(yield_pct - site_yield_pct, 2) AS vs_site_pts,
       rank() OVER (ORDER BY yield_pct) AS worst_rank,
       round(median_cycle_seconds::numeric, 2) AS median_cycle_seconds
  FROM scored
 ORDER BY yield_pct, factory_site_id, line_id;
