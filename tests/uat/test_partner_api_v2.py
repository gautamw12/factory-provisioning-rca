import copy
import json
import re
from pathlib import Path

import pytest
import yaml

from provisioning.auth import issue_token
from provisioning.contract import ContractError, ContractValidator

ROOT = Path(__file__).resolve().parents[2]
SUITE = yaml.safe_load((ROOT / "docs" / "uat" / "cases.yaml").read_text())
FIXTURES = json.loads((ROOT / SUITE["fixtures"]).read_text())
PILOT = SUITE["pilot_partner"]
URL = "/v1/webhooks/provisioning"


def dig(body: dict, path: str):
    node = body
    for part in path.split("."):
        node = node[part]
    return node


def has_path(body: dict, path: str) -> bool:
    try:
        dig(body, path)
    except KeyError:
        return False
    return True


def apply_patch(event: dict, patch: dict | None) -> dict:
    event = copy.deepcopy(event)
    for path in (patch or {}).get("remove", []):
        *parents, key = path.split(".")
        dig(event, ".".join(parents)).pop(key) if parents else event.pop(key)
    for path, value in (patch or {}).get("set", {}).items():
        *parents, key = path.split(".")
        node = event
        for part in parents:
            node = node.setdefault(part, {})
        node[key] = value
    return event


def expand(layer: str) -> list:
    return [
        pytest.param(case, name, id=f"{case['id']}-{name}")
        for case in SUITE["cases"]
        if case["layer"] == layer
        for name in case.get("events", [case.get("event")])
    ]


@pytest.mark.parametrize(("case", "event_name"), expand("contract"))
def test_contract_case(case, event_name, registry):
    enabled = frozenset({PILOT}) if case["v2_enabled"] else frozenset()
    validator = ContractValidator(ROOT / "contracts", registry, enabled)
    event = apply_patch(FIXTURES[event_name], case.get("patch"))
    expect = case["expect"]

    if expect["result"] == "accepted":
        canonical = validator.validate(event, PILOT)
        for path, value in expect.get("canonical", {}).items():
            assert dig(canonical, path) == value
        for path in expect.get("canonical_absent", []):
            assert not has_path(canonical, path)
        return

    with pytest.raises(ContractError) as excinfo:
        validator.validate(event, PILOT)
    assert excinfo.value.code == expect["error_code"]
    for fragment in expect.get("detail_contains", []):
        assert fragment in excinfo.value.detail


@pytest.mark.parametrize(("case", "event_name"), expand("gateway"))
def test_gateway_case(case, event_name, registry, client, producer):
    event = apply_patch(FIXTURES[event_name], case.get("patch"))
    token = issue_token(registry.partner(PILOT), event["factory_site_id"], event["line_id"])
    headers = {"Authorization": f"Bearer {token}"}
    if case["idempotency_key"]:
        headers["Idempotency-Key"] = event["event_id"]
    expect = case["expect"]

    response = client.post(URL, json=event, headers=headers)

    assert response.status_code == expect["status"]
    if "error_code" in expect:
        assert response.json()["error"]["code"] == expect["error_code"]
    assert len(producer.sent) == expect["produced"]
    if "header_present" in expect:
        assert expect["header_present"] in producer.sent[0].headers
    for secret in expect.get("stored_excludes", []):
        assert all(secret not in record.value.decode() for record in producer.sent)


def test_every_requirement_has_a_uat_case():
    brd = (ROOT / SUITE["brd"]).read_text()
    required = set(re.findall(r"^\| (BR-\d+) \|", brd, flags=re.M))
    covered = {c["requirement"] for c in SUITE["cases"] + SUITE["stack_cases"]}
    assert required, "no requirements found in the BRD"
    assert required - covered == set()
    assert covered - required == set()


def test_case_ids_are_unique_and_sequential():
    ids = [c["id"] for c in SUITE["cases"] + SUITE["stack_cases"]]
    assert ids == [f"UAT-V2-{n:02d}" for n in range(1, len(ids) + 1)]
