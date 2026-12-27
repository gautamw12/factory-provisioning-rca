import json
import os
import time
from datetime import UTC, datetime

import httpx
import psycopg
import pytest

pytestmark = pytest.mark.e2e

FAULT_URL = os.environ.get("FAULT_URL", "http://localhost:8090")
DSN = os.environ.get(
    "POSTGRES_RO_DSN", "postgresql://triage_ro:triage_ro@localhost:5432/provisioning"
)
DETECTION_TIMEOUT = 240

DRILLS = [
    ("duplicate_serial", "duplicate_serial", {"partner_id": "us-lonestar"}),
    ("expired_credential", "auth_failure_burst", {"factory_site_id": "ORK1", "line_id": "L03"}),
    (
        "schema_drift",
        "dlq_spike",
        {"partner_id": "apac-pearldelta", "error_code": "SCHEMA_VIOLATION"},
    ),
    ("consumer_lag", "consumer_lag", {"factory_site_id": "MAA1"}),
    ("pii_leak", "pii_leak", {"partner_id": "emea-moravia"}),
    ("recon_drift", "reconciliation_gap", {}),
]


def query(sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(DSN) as conn:
        return conn.execute(sql, params).fetchall()


def wait_for(probe, timeout: float, interval: float = 5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(interval)
    return None


@pytest.fixture(scope="module", autouse=True)
def clean_fault_state():
    httpx.post(f"{FAULT_URL}/faults/reset").raise_for_status()
    yield
    httpx.post(f"{FAULT_URL}/faults/reset").raise_for_status()


def test_healthy_traffic_reaches_the_ledger_and_reconciles():
    def settled():
        rows = dict(
            query(
                """
                SELECT recon_status, count(*)
                  FROM reporting.receipt_reconciliation
                 WHERE received_at BETWEEN now() - interval '90 seconds'
                                       AND now() - interval '45 seconds'
                 GROUP BY recon_status
                """
            )
        )
        return rows if rows.get("IN_LEDGER", 0) > 500 else None

    rows = wait_for(settled, timeout=120)
    assert rows, "no settled traffic in the ledger; is the simulator running?"
    assert rows.get("MISSING", 0) == 0
    assert rows.get("AUDIT_WITHOUT_LEDGER", 0) == 0


@pytest.mark.parametrize(("fault", "category", "scope"), DRILLS, ids=[d[0] for d in DRILLS])
def test_fault_opens_a_matching_incident(fault, category, scope):
    started = datetime.now(UTC)
    httpx.post(f"{FAULT_URL}/faults/{fault}/enable").raise_for_status()
    try:
        incident = wait_for(
            lambda: query(
                """
                SELECT incident_id, severity, runbook
                  FROM ops.incident_ticket
                 WHERE category = %s AND opened_at >= %s AND scope @> %s::jsonb
                 LIMIT 1
                """,
                (category, started, json.dumps(scope)),
            ),
            timeout=DETECTION_TIMEOUT,
        )
    finally:
        httpx.post(f"{FAULT_URL}/faults/{fault}/disable").raise_for_status()

    assert incident, f"{fault} did not open a {category} incident in {DETECTION_TIMEOUT}s"
    _, severity, runbook = incident[0]
    assert severity in {"SEV1", "SEV2", "SEV3"}
    assert runbook
