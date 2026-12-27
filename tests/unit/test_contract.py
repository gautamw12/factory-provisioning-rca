import pytest

from provisioning.contract import ContractError

PARTNER = "apac-pearldelta"


@pytest.mark.parametrize("name", ["serial_bound_v1", "firmware_verified_v1", "device_activated_v1"])
def test_v1_events_pass_unchanged(contract, events, name):
    assert contract.validate(events[name], PARTNER) is events[name]


def test_renamed_hash_field_is_a_schema_violation(contract, events):
    with pytest.raises(ContractError) as excinfo:
        contract.validate(events["firmware_verified_drifted"], PARTNER)
    assert excinfo.value.code == "SCHEMA_VIOLATION"
    assert "'firmware_hash' is a required property" in excinfo.value.detail
    assert "fw_sha256" in excinfo.value.detail


def test_v2_is_rejected_until_partner_is_enabled(contract, events):
    with pytest.raises(ContractError) as excinfo:
        contract.validate(events["firmware_verified_v2"], PARTNER)
    assert excinfo.value.code == "UNSUPPORTED_SCHEMA_VERSION"
    assert PARTNER in excinfo.value.detail


def test_v2_firmware_event_is_normalised_to_canonical_field(contract_v2, events):
    original = events["firmware_verified_v2"]
    canonical = contract_v2.validate(original, PARTNER)
    assert canonical["payload"]["firmware_hash"] == original["payload"]["fw_sha256"]
    assert "fw_sha256" not in canonical["payload"]
    assert "fw_sha256" in original["payload"]


def test_v2_enabled_partner_can_still_send_v1(contract_v2, events):
    assert contract_v2.validate(events["firmware_verified_v1"], PARTNER)


def test_v2_enablement_is_per_partner(contract_v2, events):
    event = events["firmware_verified_v2"]
    event["partner_id"] = "emea-halden"
    with pytest.raises(ContractError) as excinfo:
        contract_v2.validate(event, "emea-halden")
    assert excinfo.value.code == "UNSUPPORTED_SCHEMA_VERSION"


def test_v2_has_no_free_text_notes(contract_v2, events):
    event = events["serial_bound_v2"]
    event["metadata"]["notes"] = "call the line lead"
    with pytest.raises(ContractError) as excinfo:
        contract_v2.validate(event, PARTNER)
    assert "notes" in excinfo.value.detail


def test_unpublished_version_is_rejected(contract, events):
    event = events["serial_bound_v1"]
    event["schema_version"] = "3.0"
    with pytest.raises(ContractError) as excinfo:
        contract.validate(event, PARTNER)
    assert excinfo.value.code == "UNSUPPORTED_SCHEMA_VERSION"


def test_body_partner_must_match_credential(contract, events):
    with pytest.raises(ContractError) as excinfo:
        contract.validate(events["serial_bound_v1"], "us-lonestar")
    assert excinfo.value.code == "PARTNER_MISMATCH"


@pytest.mark.parametrize(
    ("field", "value", "fragment"),
    [
        ("device_serial", "sz1k3f00002a", "device_serial"),
        ("event_id", "not-a-uuid", "event_id"),
        ("occurred_at", "03/11/2026 08:15", "occurred_at"),
        ("event_type", "device.shipped", "event_type"),
    ],
)
def test_malformed_envelope_fields(contract, events, field, value, fragment):
    event = events["serial_bound_v1"]
    event[field] = value
    with pytest.raises(ContractError) as excinfo:
        contract.validate(event, PARTNER)
    assert excinfo.value.code == "SCHEMA_VIOLATION"
    assert fragment in excinfo.value.detail


def test_missing_required_field_names_the_field(contract, events):
    event = events["device_activated_v1"]
    del event["payload"]["network_credential_id"]
    with pytest.raises(ContractError) as excinfo:
        contract.validate(event, PARTNER)
    assert "network_credential_id" in excinfo.value.detail
