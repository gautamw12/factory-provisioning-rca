CREATE ROLE triage_ro LOGIN PASSWORD 'triage_ro';
CREATE ROLE grafana_ro LOGIN PASSWORD 'grafana_ro';

GRANT USAGE ON SCHEMA ref, ingest, ledger, ops, reporting TO triage_ro, grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA ref, ingest, ledger, ops, reporting TO triage_ro, grafana_ro;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA reporting TO triage_ro, grafana_ro;
GRANT pg_read_all_stats TO triage_ro;

ALTER DEFAULT PRIVILEGES IN SCHEMA ref, ingest, ledger, ops, reporting
    GRANT SELECT ON TABLES TO triage_ro, grafana_ro;

ALTER ROLE triage_ro SET default_transaction_read_only = on;
ALTER ROLE triage_ro SET statement_timeout = '8s';
ALTER ROLE triage_ro SET search_path = reporting, ops, ledger, ingest, ref;

ALTER ROLE grafana_ro SET default_transaction_read_only = on;
ALTER ROLE grafana_ro SET statement_timeout = '30s';
