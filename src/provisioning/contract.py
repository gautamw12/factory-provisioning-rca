import copy
import json
from pathlib import Path

from jsonschema import Draft202012Validator

from provisioning.registry import Registry

SCHEMA_FILES = {
    "1.0": "provisioning_event.v1.schema.json",
    "2.0": "provisioning_event.v2.schema.json",
}


class ContractError(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


class ContractValidator:
    def __init__(self, contracts_dir: Path, registry: Registry, v2_partners: frozenset[str]):
        self.registry = registry
        self.v2_partners = v2_partners
        self.validators = {
            version: Draft202012Validator(json.loads((contracts_dir / name).read_text()))
            for version, name in SCHEMA_FILES.items()
        }

    def accepted_versions(self, partner_id: str) -> set[str]:
        partner = self.registry.partner(partner_id)
        versions = set(partner.accepted_schema_versions) if partner else set()
        if partner_id in self.v2_partners:
            versions.add("2.0")
        return versions

    def violations(self, body: dict, version: str) -> list[str]:
        errors = sorted(
            self.validators[version].iter_errors(body),
            key=lambda e: [str(p) for p in e.absolute_path],
        )
        return [f"{'/'.join(str(p) for p in e.absolute_path) or '$'}: {e.message}" for e in errors]

    def validate(self, body: dict, partner_id: str) -> dict:
        declared = body.get("schema_version")
        if isinstance(declared, str) and declared not in self.validators:
            raise ContractError(
                "UNSUPPORTED_SCHEMA_VERSION",
                f"schema_version {declared} is not a published contract",
            )
        version = declared if isinstance(declared, str) else "1.0"
        if version not in self.accepted_versions(partner_id):
            raise ContractError(
                "UNSUPPORTED_SCHEMA_VERSION",
                f"partner {partner_id} is not enabled for contract {version}",
            )
        problems = self.violations(body, version)
        if problems:
            raise ContractError("SCHEMA_VIOLATION", "; ".join(problems[:3]))
        if body["partner_id"] != partner_id:
            raise ContractError(
                "PARTNER_MISMATCH",
                f"body partner_id {body['partner_id']} does not match credential {partner_id}",
            )
        return self.normalise(body)

    @staticmethod
    def normalise(body: dict) -> dict:
        if body["schema_version"] != "2.0" or body["event_type"] != "firmware.verified":
            return body
        canonical = copy.deepcopy(body)
        canonical["payload"]["firmware_hash"] = canonical["payload"].pop("fw_sha256")
        return canonical
