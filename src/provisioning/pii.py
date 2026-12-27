import copy
import hashlib
import hmac
import re
from dataclasses import asdict, dataclass

PATTERNS = (
    ("email", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")),
    ("operator_id", re.compile(r"\bOP-\d{6}\b")),
    ("phone", re.compile(r"\+\d{1,3}(?:[ -]?\d{2,4}){2,4}")),
)


@dataclass(frozen=True)
class Finding:
    field_path: str
    pii_type: str
    occurrences: int

    def as_dict(self) -> dict:
        return asdict(self)


class PiiGuard:
    def __init__(self, salt: str):
        self._key = salt.encode()

    def token(self, kind: str, value: str) -> str:
        digest = hmac.new(self._key, value.strip().lower().encode(), hashlib.sha256).hexdigest()
        return f"<{kind}:{digest[:12]}>"

    def scrub_text(self, text: str) -> tuple[str, dict[str, int]]:
        counts: dict[str, int] = {}
        for kind, pattern in PATTERNS:
            text, hits = pattern.subn(lambda m, kind=kind: self.token(kind, m.group()), text)
            if hits:
                counts[kind] = hits
        return text, counts

    def scrub(self, body: dict) -> tuple[dict, list[Finding]]:
        metadata = body.get("metadata")
        if not isinstance(metadata, dict):
            return body, []
        cleaned = copy.deepcopy(metadata)
        findings: list[Finding] = []
        self._walk(cleaned, "metadata", findings)
        if not findings:
            return body, []
        return {**body, "metadata": cleaned}, findings

    def _walk(self, node: dict | list, path: str, findings: list[Finding]) -> None:
        items = node.items() if isinstance(node, dict) else enumerate(node)
        for key, value in items:
            child = f"{path}.{key}"
            if isinstance(value, str):
                scrubbed, counts = self.scrub_text(value)
                if counts:
                    node[key] = scrubbed
                    findings.extend(Finding(child, kind, n) for kind, n in counts.items())
            elif isinstance(value, dict | list):
                self._walk(value, child, findings)
