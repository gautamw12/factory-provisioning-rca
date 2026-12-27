WITH incomplete AS (
    SELECT d.device_serial,
           d.partner_id,
           d.factory_site_id,
           d.line_id,
           d.status,
           d.created_at,
           d.bound_event_id IS NULL AS missing_binding,
           d.firmware_event_id IS NULL AS missing_firmware_check,
           d.activation_event_id IS NULL AS missing_activation
      FROM ledger.device_provisioning d
     WHERE d.created_at >= now() - interval '6 hours'
       AND d.created_at < now() - interval '2 minutes'
       AND d.status <> 'ACTIVATED'
       AND COALESCE(d.firmware_result, 'PASS') = 'PASS'
),
explained AS (
    SELECT i.*,
           (SELECT q.error_code
              FROM ingest.dlq_event q
             WHERE q.device_serial = i.device_serial
               AND q.replayed_at IS NULL
             ORDER BY q.failed_at DESC
             LIMIT 1) AS open_dlq_error,
           EXISTS (SELECT 1
                     FROM reporting.receipt_reconciliation rr
                    WHERE rr.device_serial = i.device_serial
                      AND rr.recon_status IN ('AUDIT_WITHOUT_LEDGER', 'MISSING')) AS reconciliation_gap
      FROM incomplete i
)
SELECT partner_id,
       factory_site_id,
       line_id,
       CASE
           WHEN open_dlq_error IS NOT NULL THEN 'stage event in DLQ: ' || open_dlq_error
           WHEN reconciliation_gap THEN 'accepted at gateway, not committed to ledger'
           ELSE 'stage event never accepted by the gateway'
       END AS likely_cause,
       count(*) AS devices,
       count(*) FILTER (WHERE missing_binding) AS no_binding,
       count(*) FILTER (WHERE missing_firmware_check) AS no_firmware_check,
       count(*) FILTER (WHERE missing_activation) AS no_activation,
       min(created_at) AS first_device_at,
       max(created_at) AS last_device_at
  FROM explained
 GROUP BY partner_id, factory_site_id, line_id, likely_cause
 ORDER BY devices DESC;
