import random
import statistics
from pathlib import Path

import pytest

from provisioning.contract import ContractError
from simulator import payloads
from simulator.faults import FaultBoard, UnknownFault, roll

FAULTS = Path(__file__).resolve().parents[2] / "config" / "faults.yaml"


@pytest.fixture
def board():
    return FaultBoard(FAULTS)


def test_all_six_faults_start_disabled(board):
    snapshot = board.snapshot()
    assert {f["name"] for f in snapshot} == {
        "duplicate_serial",
        "expired_credential",
        "schema_drift",
        "consumer_lag",
        "pii_leak",
        "recon_drift",
    }
    assert not any(f["enabled"] for f in snapshot)
    assert board.params("schema_drift") is None


def test_enable_with_override_then_disable_restores_defaults(board):
    board.enable("recon_drift", {"rate": 0.05})
    assert board.params("recon_drift")["rate"] == 0.05
    board.disable("recon_drift")
    assert board.params("recon_drift") is None
    board.enable("recon_drift")
    assert board.params("recon_drift")["rate"] == 0.008


def test_unknown_fault_and_unknown_parameter_are_rejected(board):
    with pytest.raises(UnknownFault):
        board.enable("disk_full")
    with pytest.raises(ValueError, match="unknown parameters"):
        board.enable("schema_drift", {"partner": "emea-halden"})


def test_roll_is_a_pure_function_of_serial_and_salt():
    assert roll("SZ1K3F00002A", "duplicate") == roll("SZ1K3F00002A", "duplicate")
    assert roll("SZ1K3F00002A", "duplicate") != roll("SZ1K3F00002A", "firmware")


def test_roll_is_close_to_uniform():
    values = [roll(f"AU1K3F{payloads.base34(n, 6)}", "duplicate") for n in range(20000)]
    assert 0.48 < statistics.mean(values) < 0.52
    assert 0.11 < sum(v < 0.12 for v in values) / len(values) < 0.13


def test_base34_is_fixed_width_and_ordered():
    assert payloads.base34(0, 6) == "000000"
    assert payloads.base34(34, 6) == "000010"
    assert payloads.base34(33, 3) < payloads.base34(34, 3)


@pytest.mark.parametrize("event_type", ["serial.bound", "firmware.verified", "device.activated"])
def test_simulated_events_satisfy_contract_v1(registry, contract, event_type):
    rng = random.Random(7)
    for partner, site in registry.all_sites():
        for line in site.lines:
            payload = {
                "serial.bound": payloads.serial_bound(line),
                "firmware.verified": payloads.firmware_verified(line, passed=True, drifted=False),
                "device.activated": payloads.device_activated(rng),
            }[event_type]
            serial = f"{site.factory_site_id[:2]}{line.line_id[-1]}K3F000001"
            event = payloads.envelope(partner, site, line, serial, event_type, payload, "note")
            contract.validate(event, partner.partner_id)


def test_drifted_firmware_event_fails_contract_v1(registry, contract):
    partner, site = registry.site("SZX2")
    line = site.lines[0]
    payload = payloads.firmware_verified(line, passed=True, drifted=True)
    event = payloads.envelope(partner, site, line, "SZ1K3F000001", "firmware.verified", payload)
    with pytest.raises(ContractError):
        contract.validate(event, partner.partner_id)


def test_pii_note_contains_the_three_identifier_kinds(registry):
    from provisioning.pii import PiiGuard

    partner = registry.partner("emea-moravia")
    kinds = set()
    rng = random.Random(3)
    for _ in range(30):
        _, counts = PiiGuard("salt").scrub_text(payloads.pii_note(rng, partner))
        kinds.update(counts)
    assert kinds == {"email", "operator_id", "phone"}
