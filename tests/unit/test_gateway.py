import json
import time

import pytest

from provisioning import topics
from provisioning.auth import issue_token

URL = "/v1/webhooks/provisioning"


@pytest.fixture
def auth(registry):
    token = issue_token(registry.partner("apac-pearldelta"), "SZX2", "L01")
    return {"Authorization": f"Bearer {token}"}


def test_accepted_event_is_produced_to_the_site_partition(client, producer, auth, events):
    event = events["serial_bound_v1"]
    response = client.post(URL, json=event, headers={**auth, "Idempotency-Key": event["event_id"]})
    assert response.status_code == 200
    assert response.json()["status"] == "accepted"

    (record,) = producer.sent
    assert record.topic == topics.RAW
    assert record.partition == 2
    assert json.loads(record.value) == event
    assert record.headers["partner_id"] == b"apac-pearldelta"
    assert record.headers["idempotency_key"] == event["event_id"].encode()
    assert record.headers["trace_id"].decode() == response.json()["trace_id"]


def test_missing_token(client, producer, events):
    response = client.post(URL, json=events["serial_bound_v1"])
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "missing_token"
    assert producer.sent == []


def test_expired_token(client, producer, registry, events):
    partner = registry.partner("apac-pearldelta")
    token = issue_token(partner, "SZX2", "L01", ttl_seconds=60, issued_at=time.time() - 3600)
    response = client.post(
        URL, json=events["serial_bound_v1"], headers={"Authorization": f"Bearer {token}"}
    )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "token_expired"
    assert producer.sent == []


def test_credential_for_another_line_is_forbidden(client, producer, registry, events):
    token = issue_token(registry.partner("apac-pearldelta"), "SZX2", "L02")
    response = client.post(
        URL, json=events["serial_bound_v1"], headers={"Authorization": f"Bearer {token}"}
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "line_scope_mismatch"
    assert producer.sent == []


def test_credential_for_another_site_is_forbidden(client, registry, events):
    token = issue_token(registry.partner("apac-coromandel"), "MAA1", "L01")
    response = client.post(
        URL, json=events["serial_bound_v1"], headers={"Authorization": f"Bearer {token}"}
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "site_scope_mismatch"


def test_body_must_be_a_json_object(client, auth):
    response = client.post(URL, content=b"[1, 2", headers=auth)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_json"


def test_contract_violations_are_left_to_the_validator(client, producer, auth, events):
    response = client.post(URL, json=events["firmware_verified_drifted"], headers=auth)
    assert response.status_code == 200
    assert len(producer.sent) == 1


def test_v2_requires_an_idempotency_key(client, producer, auth, events):
    response = client.post(URL, json=events["serial_bound_v2"], headers=auth)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "idempotency_key_required"
    assert producer.sent == []


def test_pii_is_masked_before_the_payload_leaves_the_gateway(client, producer, auth, events):
    event = events["serial_bound_v1"]
    event["metadata"]["notes"] = "signed off by li.wei@pearldelta.example, OP-552201"
    response = client.post(URL, json=event, headers=auth)
    assert response.status_code == 200

    raw, alert = producer.sent
    stored = raw.value.decode()
    assert "li.wei" not in stored
    assert "OP-552201" not in stored
    assert raw.headers["pii_redactions"] == b"2"

    assert alert.topic == topics.COMPLIANCE_ALERTS
    body = json.loads(alert.value)
    assert body["gdpr_scope"] is False
    assert {f["pii_type"] for f in body["findings"]} == {"email", "operator_id"}
    assert "li.wei" not in alert.value.decode()
