import hashlib
import random
import uuid
from datetime import UTC, datetime

from provisioning.registry import Line, Partner, Site

ALPHABET = "0123456789ABCDEFGHJKLMNPQRSTUVWXYZ"
FIRMWARE = {"N41": "8.3.1", "N43": "8.3.2", "T90": "5.12.0", "T92": "5.12.4"}
STATIONS = {"serial.bound": "ST01", "firmware.verified": "ST02", "device.activated": "ST03"}

BENIGN_NOTES = (
    "fixture recalibrated at shift start",
    "rework: reseated display flex",
    "retest after torque driver swap",
    "label reprint",
    "golden unit check passed",
)

TECHNICIANS = (
    ("jana", "novakova"),
    ("petr", "svoboda"),
    ("lucie", "dvorakova"),
    ("tomas", "kral"),
    ("eva", "horakova"),
    ("martin", "prochazka"),
)

PII_TEMPLATES = (
    "rework signed off by {email} ({operator})",
    "station handover: {operator}, questions to {email} or {phone}",
    "fixture drift reported by {email}, operator {operator} re-ran the check",
)


def base34(value: int, width: int) -> str:
    digits = []
    for _ in range(width):
        value, remainder = divmod(value, len(ALPHABET))
        digits.append(ALPHABET[remainder])
    return "".join(reversed(digits))


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def shift_letter() -> str:
    return "ABC"[datetime.now(UTC).hour // 8]


def firmware_hash(model_code: str) -> str:
    return hashlib.sha256(f"{model_code}:{FIRMWARE[model_code]}".encode()).hexdigest()


def pii_note(rng: random.Random, partner: Partner) -> str:
    first, last = rng.choice(TECHNICIANS)
    domain = partner.partner_id.split("-", 1)[1]
    return rng.choice(PII_TEMPLATES).format(
        email=f"{first}.{last}@{domain}-precision.example",
        operator=f"OP-{rng.randrange(100000, 999999)}",
        phone=f"+420 5{rng.randrange(10, 99)} {rng.randrange(100, 999)} {rng.randrange(100, 999)}",
    )


def envelope(
    partner: Partner,
    site: Site,
    line: Line,
    serial: str,
    event_type: str,
    payload: dict,
    notes: str | None = None,
) -> dict:
    metadata = {
        "station_id": f"{site.factory_site_id}-{line.line_id}-{STATIONS[event_type]}",
        "shift": shift_letter(),
    }
    if notes:
        metadata["notes"] = notes
    return {
        "schema_version": "1.0",
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "occurred_at": now_iso(),
        "partner_id": partner.partner_id,
        "factory_site_id": site.factory_site_id,
        "line_id": line.line_id,
        "device_serial": serial,
        "payload": payload,
        "metadata": metadata,
    }


def serial_bound(line: Line) -> dict:
    return {"model_code": line.model_code, "build_stage": "MP"}


def firmware_verified(line: Line, passed: bool, drifted: bool) -> dict:
    hash_field = "fw_sha256" if drifted else "firmware_hash"
    return {
        "firmware_version": FIRMWARE[line.model_code],
        hash_field: firmware_hash(line.model_code),
        "verification_result": "PASS" if passed else "FAIL",
    }


def device_activated(rng: random.Random) -> dict:
    return {
        "network_credential_id": f"nc_{rng.getrandbits(80):020x}",
        "activation_result": "SUCCESS",
    }
