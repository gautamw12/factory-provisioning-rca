import pytest

from triage_mcp.sqlguard import RejectedQuery, read_only_statement


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "select * from ledger.device_provisioning limit 5;",
        "WITH d AS (SELECT 1) SELECT * FROM d",
        "EXPLAIN SELECT count(*) FROM ingest.webhook_receipt",
        "-- which partner?\nSELECT partner_id FROM ref.partner",
        "/* lead-in */ SELECT now()",
    ],
)
def test_read_statements_are_accepted(sql):
    assert read_only_statement(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM ledger.device_provisioning",
        "UPDATE ops.incident_ticket SET status = 'RESOLVED'",
        "INSERT INTO ref.partner VALUES ('x')",
        "DROP TABLE ledger.provisioning_audit",
        "TRUNCATE ingest.dlq_event",
        "COPY ledger.device_provisioning TO '/tmp/out.csv'",
        "SET default_transaction_read_only = off",
        "-- harmless\nDELETE FROM ops.signal_sample",
    ],
)
def test_write_statements_are_rejected(sql):
    with pytest.raises(RejectedQuery, match="not allowed"):
        read_only_statement(sql)


def test_stacked_statements_are_rejected():
    with pytest.raises(RejectedQuery, match="one statement"):
        read_only_statement("SELECT 1; DROP TABLE ref.partner")


def test_empty_query_is_rejected():
    with pytest.raises(RejectedQuery, match="empty"):
        read_only_statement("  -- nothing here\n ;")


def test_trailing_semicolon_is_trimmed():
    assert read_only_statement("SELECT 1 ;  ") == "SELECT 1"
