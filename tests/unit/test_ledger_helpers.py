import json
import uuid

from provisioning.chaos import ChaosHooks
from provisioning.ids import as_uuid
from provisioning.ledger import STAGE_SQL, event_params
from provisioning.replay import move_key, parse_remaps

HEADERS = {
    "trace_id": "0af7651916cd43dd8448eb211c80319c",
    "received_at": "2026-11-03T08:15:02.140Z",
    "partner_id": "apac-pearldelta",
}


def test_event_params_flatten_payload_and_headers(events):
    params = event_params(json.dumps(events["firmware_verified_v1"]).encode(), HEADERS)
    assert params["firmware_result"] == "PASS"
    assert params["firmware_version"] == "8.3.1"
    assert params["trace_id"] == HEADERS["trace_id"]
    assert params["idempotency_key"] is None
    assert params["retry_attempt"] == 0
    assert params["model_code"] is None


def test_every_event_type_has_a_stage_statement(events):
    for name in ("serial_bound_v1", "firmware_verified_v1", "device_activated_v1"):
        assert events[name]["event_type"] in STAGE_SQL


def test_commit_abort_rate_matches_configuration():
    chaos = ChaosHooks()
    chaos.active = {"recon_drift": {"event_type": "device.activated", "rate": 0.008}}
    ids = [str(uuid.UUID(int=n * 7919 + 13)) for n in range(50000)]
    aborted = sum(chaos.aborts_commit("device.activated", i) for i in ids)
    assert 300 < aborted < 500
    assert not any(chaos.aborts_commit("serial.bound", i) for i in ids[:1000])


def test_commit_abort_is_deterministic_per_event():
    chaos = ChaosHooks()
    chaos.active = {"recon_drift": {"event_type": "device.activated", "rate": 0.5}}
    event_id = "c4d2e8a1-6f3b-4a7c-b5d9-1e0f2a3b4c03"
    assert chaos.aborts_commit("device.activated", event_id) == chaos.aborts_commit(
        "device.activated", event_id
    )


def test_write_delay_only_applies_to_the_configured_site():
    chaos = ChaosHooks()
    assert chaos.write_delay_seconds("MAA1") == 0
    chaos.active = {"consumer_lag": {"factory_site_id": "MAA1", "write_delay_ms": 60}}
    assert chaos.write_delay_seconds("MAA1") == 0.06
    assert chaos.write_delay_seconds("SZX2") == 0


def test_move_key_renames_nested_field(events):
    body = events["firmware_verified_drifted"]
    assert move_key(body, "payload.fw_sha256", "payload.firmware_hash")
    assert "fw_sha256" not in body["payload"]
    assert len(body["payload"]["firmware_hash"]) == 64


def test_move_key_is_a_no_op_when_source_is_absent(events):
    body = events["serial_bound_v1"]
    before = json.dumps(body)
    assert not move_key(body, "payload.fw_sha256", "payload.firmware_hash")
    assert json.dumps(body) == before


def test_parse_remaps():
    assert parse_remaps(["payload.a=payload.b"]) == [("payload.a", "payload.b")]


def test_as_uuid_tolerates_bad_input():
    assert as_uuid("C4D2E8A1-6F3B-4A7C-B5D9-1E0F2A3B4C03") == "c4d2e8a1-6f3b-4a7c-b5d9-1e0f2a3b4c03"
    assert as_uuid("nope") is None
    assert as_uuid(42) is None
