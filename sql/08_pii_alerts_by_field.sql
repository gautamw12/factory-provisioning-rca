SELECT c.partner_id,
       p.region,
       c.factory_site_id,
       c.gdpr_scope,
       c.field_path,
       c.pii_type,
       count(DISTINCT c.trace_id) AS events_with_pii,
       sum(c.occurrences) AS values_masked,
       count(DISTINCT c.line_id) AS lines,
       min(c.detected_at) AS first_detected,
       max(c.detected_at) AS last_detected,
       round(100.0 * count(DISTINCT c.trace_id)
             / NULLIF((SELECT count(*)
                         FROM ingest.webhook_receipt r
                        WHERE r.partner_id = c.partner_id
                          AND r.received_at BETWEEN min(c.detected_at) AND max(c.detected_at)), 0),
             1) AS pct_of_partner_events
  FROM ops.compliance_alert c
  JOIN ref.partner p USING (partner_id)
 WHERE c.detected_at >= now() - interval '24 hours'
 GROUP BY c.partner_id, p.region, c.factory_site_id, c.gdpr_scope, c.field_path, c.pii_type
 ORDER BY c.gdpr_scope DESC, events_with_pii DESC;
