CREATE VIEW reporting.receipt_reconciliation AS
WITH ledger_watermark AS (
    SELECT s.factory_site_id,
           (SELECT max(a.received_at)
              FROM ledger.provisioning_audit a
             WHERE a.factory_site_id = s.factory_site_id) AS watermark
      FROM ref.factory_site s
)
SELECT r.kafka_partition,
       r.kafka_offset,
       r.event_id,
       r.trace_id,
       r.partner_id,
       r.factory_site_id,
       r.line_id,
       r.device_serial,
       r.event_type,
       r.received_at,
       r.archive_object,
       a.outcome AS audit_outcome,
       a.recorded_at AS audit_recorded_at,
       CASE
           WHEN a.event_id IS NOT NULL AND a.outcome <> 'COMMITTED' THEN a.outcome
           WHEN a.event_id IS NOT NULL AND d.device_serial IS NOT NULL THEN 'IN_LEDGER'
           WHEN a.event_id IS NOT NULL THEN 'AUDIT_WITHOUT_LEDGER'
           WHEN q.awaiting_replay THEN 'DLQ'
           WHEN q.last_replayed_at > now() - interval '2 minutes' THEN 'IN_FLIGHT'
           WHEN r.received_at > COALESCE(w.watermark, '-infinity') - interval '30 seconds'
               THEN 'IN_FLIGHT'
           ELSE 'MISSING'
       END AS recon_status
  FROM ingest.webhook_receipt r
  LEFT JOIN ledger.provisioning_audit a
         ON a.event_id = r.event_id
  LEFT JOIN ledger.device_provisioning d
         ON d.device_serial = r.device_serial
        AND r.event_id IN (d.bound_event_id, d.firmware_event_id, d.activation_event_id)
  LEFT JOIN ledger_watermark w
         ON w.factory_site_id = r.factory_site_id
  LEFT JOIN LATERAL (
        SELECT bool_or(e.replayed_at IS NULL) AS awaiting_replay,
               max(e.replayed_at) AS last_replayed_at
          FROM ingest.dlq_event e
         WHERE e.trace_id = r.trace_id
       ) q ON true;

CREATE VIEW reporting.ledger_latency_minute AS
SELECT date_trunc('minute', a.recorded_at) AS minute,
       a.partner_id,
       a.factory_site_id,
       count(*) AS events,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY a.latency_ms)::numeric, 1) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY a.latency_ms)::numeric, 1) AS p95_ms,
       round(max(a.latency_ms)::numeric, 1) AS max_ms
  FROM (SELECT recorded_at,
               partner_id,
               factory_site_id,
               extract(epoch FROM recorded_at - received_at) * 1000 AS latency_ms
          FROM ledger.provisioning_audit) a
 GROUP BY 1, 2, 3;

CREATE FUNCTION reporting.partner_sla(p_from timestamptz, p_to timestamptz)
RETURNS TABLE (
    partner_id                text,
    region                    text,
    support_tier              text,
    received                  bigint,
    in_ledger                 bigint,
    dead_lettered             bigint,
    duplicates                bigint,
    unexplained               bigint,
    in_flight                 bigint,
    success_rate_pct          numeric,
    dlq_rate_pct              numeric,
    ledger_latency_p95_ms     numeric,
    sla_min_success_rate_pct  numeric,
    sla_max_dlq_rate_pct      numeric,
    sla_latency_p95_ms        int,
    sla_breached              boolean
)
LANGUAGE sql STABLE AS $$
    WITH recon AS (
        SELECT rr.partner_id,
               count(*) AS received,
               count(*) FILTER (WHERE rr.recon_status = 'IN_LEDGER') AS in_ledger,
               count(*) FILTER (WHERE rr.recon_status = 'DLQ') AS dead_lettered,
               count(*) FILTER (WHERE rr.recon_status LIKE 'DUPLICATE%') AS duplicates,
               count(*) FILTER (WHERE rr.recon_status IN ('MISSING', 'AUDIT_WITHOUT_LEDGER'))
                   AS unexplained,
               count(*) FILTER (WHERE rr.recon_status = 'IN_FLIGHT') AS in_flight
          FROM reporting.receipt_reconciliation rr
         WHERE rr.received_at >= p_from
           AND rr.received_at < p_to
         GROUP BY rr.partner_id
    ),
    latency AS (
        SELECT a.partner_id,
               percentile_cont(0.95) WITHIN GROUP (
                   ORDER BY extract(epoch FROM a.recorded_at - a.received_at) * 1000
               ) AS p95_ms
          FROM ledger.provisioning_audit a
         WHERE a.recorded_at >= p_from
           AND a.recorded_at < p_to
         GROUP BY a.partner_id
    ),
    rates AS (
        SELECT r.*,
               round(100.0 * r.in_ledger / NULLIF(r.received - r.in_flight, 0), 3) AS success_rate_pct,
               round(100.0 * r.dead_lettered / NULLIF(r.received - r.in_flight, 0), 3) AS dlq_rate_pct
          FROM recon r
    )
    SELECT p.partner_id,
           p.region,
           s.support_tier,
           COALESCE(r.received, 0),
           COALESCE(r.in_ledger, 0),
           COALESCE(r.dead_lettered, 0),
           COALESCE(r.duplicates, 0),
           COALESCE(r.unexplained, 0),
           COALESCE(r.in_flight, 0),
           r.success_rate_pct,
           r.dlq_rate_pct,
           round(l.p95_ms::numeric, 1),
           s.min_success_rate_pct,
           s.max_dlq_rate_pct,
           s.ledger_latency_p95_ms,
           COALESCE(r.success_rate_pct < s.min_success_rate_pct, false)
               OR COALESCE(r.dlq_rate_pct > s.max_dlq_rate_pct, false)
               OR COALESCE(l.p95_ms > s.ledger_latency_p95_ms, false)
      FROM ref.partner p
      JOIN ref.sla_contract s USING (partner_id)
      LEFT JOIN rates r USING (partner_id)
      LEFT JOIN latency l USING (partner_id)
     ORDER BY p.partner_id;
$$;

CREATE VIEW reporting.incident_summary AS
SELECT i.incident_id,
       i.category,
       i.severity,
       i.status,
       i.title,
       i.partner_id,
       i.factory_site_id,
       i.opened_at,
       i.resolved_at,
       round(extract(epoch FROM COALESCE(i.resolved_at, now()) - i.opened_at)::numeric / 60, 1)
           AS duration_minutes,
       i.peak_value,
       i.threshold,
       i.runbook,
       i.root_cause
  FROM ops.incident_ticket i;

CREATE VIEW reporting.line_yield_hourly AS
SELECT date_trunc('hour', d.created_at) AS hour,
       d.partner_id,
       d.factory_site_id,
       d.line_id,
       count(*) AS devices_started,
       count(*) FILTER (WHERE d.firmware_event_id IS NOT NULL) AS firmware_checked,
       count(*) FILTER (WHERE d.firmware_result = 'FAIL') AS firmware_failed,
       count(*) FILTER (WHERE d.status = 'ACTIVATED') AS activated,
       round(100.0 * count(*) FILTER (WHERE d.status = 'ACTIVATED') / count(*), 2)
           AS first_pass_yield_pct
  FROM ledger.device_provisioning d
 GROUP BY 1, 2, 3, 4;

CREATE VIEW reporting.duplicate_serial_attempt AS
SELECT a.audit_id,
       a.recorded_at,
       a.partner_id,
       a.factory_site_id,
       a.line_id,
       a.device_serial,
       d.bound_event_id AS original_event_id,
       a.event_id AS duplicate_event_id,
       a.idempotency_key IS NOT NULL AS has_idempotency_key,
       a.retry_attempt,
       round(extract(epoch FROM a.occurred_at - d.bound_at)::numeric, 2) AS seconds_after_original,
       a.trace_id
  FROM ledger.provisioning_audit a
  JOIN ledger.device_provisioning d USING (device_serial)
 WHERE a.outcome = 'DUPLICATE_SERIAL';
