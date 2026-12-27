WITH settled_receipts AS (
    SELECT r.partner_id,
           r.event_type,
           r.event_id,
           r.device_serial,
           r.trace_id
      FROM ingest.webhook_receipt r
     WHERE r.received_at >= now() - interval '60 minutes'
       AND r.received_at < now() - interval '2 minutes'
       AND r.replayed_from IS NULL
),
classified AS (
    SELECT s.partner_id,
           s.event_type,
           a.outcome AS audit_outcome,
           EXISTS (SELECT 1
                     FROM ingest.dlq_event q
                    WHERE q.trace_id = s.trace_id) AS dead_lettered,
           COALESCE(
               s.event_id = CASE s.event_type
                                WHEN 'serial.bound' THEN d.bound_event_id
                                WHEN 'firmware.verified' THEN d.firmware_event_id
                                WHEN 'device.activated' THEN d.activation_event_id
                            END,
               false) AS in_ledger
      FROM settled_receipts s
      LEFT JOIN ledger.provisioning_audit a ON a.event_id = s.event_id
      LEFT JOIN ledger.device_provisioning d ON d.device_serial = s.device_serial
)
SELECT COALESCE(partner_id, 'ALL PARTNERS') AS partner_id,
       COALESCE(event_type, 'all events') AS event_type,
       count(*) AS accepted_at_gateway,
       count(*) FILTER (WHERE in_ledger) AS in_ledger,
       count(*) FILTER (WHERE NOT in_ledger AND dead_lettered) AS explained_by_dlq,
       count(*) FILTER (WHERE NOT in_ledger AND audit_outcome LIKE 'DUPLICATE%')
           AS explained_by_duplicate,
       count(*) FILTER (WHERE NOT in_ledger AND NOT dead_lettered AND audit_outcome = 'COMMITTED')
           AS audit_committed_but_absent,
       count(*) FILTER (WHERE NOT in_ledger AND NOT dead_lettered AND audit_outcome IS NULL)
           AS never_reached_ledger,
       round(100.0 * count(*) FILTER (
                 WHERE NOT in_ledger
                   AND NOT dead_lettered
                   AND COALESCE(audit_outcome, 'COMMITTED') = 'COMMITTED')
             / count(*), 3) AS unexplained_pct
  FROM classified
 GROUP BY GROUPING SETS ((partner_id, event_type), (partner_id), ())
 ORDER BY GROUPING(partner_id), partner_id, GROUPING(event_type), event_type;
