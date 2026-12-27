CREATE SCHEMA ref;
CREATE SCHEMA ingest;
CREATE SCHEMA ledger;
CREATE SCHEMA ops;
CREATE SCHEMA reporting;

CREATE TABLE ref.partner (
    partner_id                text PRIMARY KEY,
    name                      text NOT NULL,
    region                    text NOT NULL CHECK (region IN ('EMEA', 'APAC', 'US')),
    country                   char(2) NOT NULL,
    accepted_schema_versions  text[] NOT NULL
);

CREATE TABLE ref.factory_site (
    factory_site_id  text PRIMARY KEY,
    partner_id       text NOT NULL REFERENCES ref.partner,
    city             text NOT NULL,
    country          char(2) NOT NULL,
    timezone         text NOT NULL,
    kafka_partition  int NOT NULL UNIQUE,
    gdpr_scope       boolean NOT NULL DEFAULT false
);

CREATE TABLE ref.production_line (
    factory_site_id  text NOT NULL REFERENCES ref.factory_site,
    line_id          text NOT NULL,
    model_code       text NOT NULL,
    PRIMARY KEY (factory_site_id, line_id)
);

CREATE TABLE ref.sla_contract (
    partner_id             text PRIMARY KEY REFERENCES ref.partner,
    ledger_latency_p95_ms  int NOT NULL,
    min_success_rate_pct   numeric(5, 2) NOT NULL,
    max_dlq_rate_pct       numeric(5, 2) NOT NULL,
    support_tier           text NOT NULL
);

CREATE TABLE ingest.webhook_receipt (
    kafka_partition  int NOT NULL,
    kafka_offset     bigint NOT NULL,
    event_id         uuid,
    trace_id         text NOT NULL,
    partner_id       text NOT NULL,
    factory_site_id  text,
    line_id          text,
    device_serial    text,
    event_type       text,
    schema_version   text,
    idempotency_key  text,
    retry_attempt    int,
    pii_redactions   int NOT NULL DEFAULT 0,
    replayed_from    text,
    received_at      timestamptz NOT NULL,
    archive_object   text NOT NULL,
    PRIMARY KEY (kafka_partition, kafka_offset)
);

CREATE INDEX webhook_receipt_received_at_idx ON ingest.webhook_receipt (received_at);
CREATE INDEX webhook_receipt_event_id_idx ON ingest.webhook_receipt (event_id);
CREATE INDEX webhook_receipt_trace_id_idx ON ingest.webhook_receipt (trace_id);
CREATE INDEX webhook_receipt_serial_idx ON ingest.webhook_receipt (device_serial);

CREATE TABLE ingest.dlq_event (
    kafka_partition    int NOT NULL,
    kafka_offset       bigint NOT NULL,
    event_id           uuid,
    trace_id           text NOT NULL,
    partner_id         text NOT NULL,
    factory_site_id    text,
    line_id            text,
    device_serial      text,
    event_type         text,
    error_code         text NOT NULL,
    error_detail       text,
    failed_at          timestamptz NOT NULL,
    quarantine_object  text NOT NULL,
    replayed_at        timestamptz,
    PRIMARY KEY (kafka_partition, kafka_offset)
);

CREATE INDEX dlq_event_failed_at_idx ON ingest.dlq_event (failed_at);
CREATE INDEX dlq_event_trace_id_idx ON ingest.dlq_event (trace_id);
CREATE INDEX dlq_event_partner_error_idx ON ingest.dlq_event (partner_id, error_code);

CREATE TABLE ledger.device_provisioning (
    device_serial          text PRIMARY KEY,
    partner_id             text NOT NULL REFERENCES ref.partner,
    factory_site_id        text NOT NULL REFERENCES ref.factory_site,
    line_id                text NOT NULL,
    model_code             text,
    build_stage            text,
    bound_at               timestamptz,
    bound_event_id         uuid,
    firmware_version       text,
    firmware_hash          text,
    firmware_result        text,
    firmware_verified_at   timestamptz,
    firmware_event_id      uuid,
    network_credential_id  text,
    activation_result      text,
    activated_at           timestamptz,
    activation_event_id    uuid,
    created_at             timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at             timestamptz NOT NULL DEFAULT clock_timestamp(),
    status                 text GENERATED ALWAYS AS (
        CASE
            WHEN activation_event_id IS NOT NULL
                 AND firmware_event_id IS NOT NULL
                 AND bound_event_id IS NOT NULL THEN 'ACTIVATED'
            WHEN activation_event_id IS NOT NULL THEN 'ACTIVATED_INCOMPLETE'
            WHEN firmware_event_id IS NOT NULL THEN 'FIRMWARE_VERIFIED'
            ELSE 'BOUND'
        END
    ) STORED
);

CREATE INDEX device_provisioning_site_line_idx
    ON ledger.device_provisioning (factory_site_id, line_id, created_at);
CREATE INDEX device_provisioning_created_idx ON ledger.device_provisioning (created_at);
CREATE INDEX device_provisioning_status_idx ON ledger.device_provisioning (status, created_at);

CREATE TABLE ledger.provisioning_audit (
    audit_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id         uuid NOT NULL UNIQUE,
    event_type       text NOT NULL,
    device_serial    text NOT NULL,
    partner_id       text NOT NULL,
    factory_site_id  text NOT NULL,
    line_id          text NOT NULL,
    trace_id         text NOT NULL,
    idempotency_key  text,
    retry_attempt    int NOT NULL DEFAULT 0,
    outcome          text NOT NULL DEFAULT 'COMMITTED'
                     CHECK (outcome IN ('COMMITTED', 'DUPLICATE_SERIAL', 'DUPLICATE_STAGE')),
    replay_count     int NOT NULL DEFAULT 0,
    occurred_at      timestamptz NOT NULL,
    received_at      timestamptz NOT NULL,
    recorded_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX provisioning_audit_site_received_idx
    ON ledger.provisioning_audit (factory_site_id, received_at);
CREATE INDEX provisioning_audit_recorded_idx ON ledger.provisioning_audit (recorded_at);
CREATE INDEX provisioning_audit_serial_idx ON ledger.provisioning_audit (device_serial);
CREATE INDEX provisioning_audit_anomaly_idx
    ON ledger.provisioning_audit (recorded_at) WHERE outcome <> 'COMMITTED';

CREATE TABLE ops.compliance_alert (
    alert_id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    detected_at      timestamptz NOT NULL,
    trace_id         text NOT NULL,
    event_id         uuid,
    partner_id       text NOT NULL,
    factory_site_id  text NOT NULL,
    line_id          text,
    field_path       text NOT NULL,
    pii_type         text NOT NULL,
    occurrences      int NOT NULL,
    gdpr_scope       boolean NOT NULL,
    action_taken     text NOT NULL DEFAULT 'MASKED_AT_INGEST'
);

CREATE UNIQUE INDEX compliance_alert_finding_idx
    ON ops.compliance_alert (trace_id, field_path, pii_type);
CREATE INDEX compliance_alert_detected_idx ON ops.compliance_alert (detected_at);
CREATE INDEX compliance_alert_partner_idx ON ops.compliance_alert (partner_id, detected_at);

CREATE SEQUENCE ops.incident_seq START 1001;

CREATE TABLE ops.incident_ticket (
    incident_id       text PRIMARY KEY
                      DEFAULT 'INC-' || lpad(nextval('ops.incident_seq')::text, 6, '0'),
    category          text NOT NULL,
    severity          text NOT NULL CHECK (severity IN ('SEV1', 'SEV2', 'SEV3')),
    status            text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED')),
    title             text NOT NULL,
    scope_key         text NOT NULL,
    scope             jsonb NOT NULL,
    partner_id        text,
    factory_site_id   text,
    runbook           text,
    threshold         numeric NOT NULL,
    peak_value        numeric NOT NULL,
    opened_at         timestamptz NOT NULL DEFAULT now(),
    last_seen_at      timestamptz NOT NULL DEFAULT now(),
    resolved_at       timestamptz,
    root_cause        text,
    resolution_notes  text
);

CREATE UNIQUE INDEX incident_ticket_open_scope_idx
    ON ops.incident_ticket (category, scope_key) WHERE status = 'OPEN';
CREATE INDEX incident_ticket_opened_idx ON ops.incident_ticket (opened_at);

CREATE TABLE ops.incident_event (
    incident_event_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incident_id        text NOT NULL REFERENCES ops.incident_ticket,
    at                 timestamptz NOT NULL DEFAULT now(),
    kind               text NOT NULL CHECK (kind IN ('OPENED', 'PEAK', 'RESOLVED', 'NOTE')),
    detail             text NOT NULL
);

CREATE INDEX incident_event_incident_idx ON ops.incident_event (incident_id, at);

CREATE TABLE ops.signal_sample (
    sampled_at       timestamptz NOT NULL,
    rule             text NOT NULL,
    scope_key        text NOT NULL,
    partner_id       text,
    factory_site_id  text,
    value            numeric NOT NULL
);

CREATE INDEX signal_sample_rule_time_idx ON ops.signal_sample (rule, sampled_at);
