import copy
import zlib
from datetime import UTC, datetime
from pathlib import Path

import yaml


def roll(serial: str, salt: str) -> float:
    return zlib.crc32(f"{salt}:{serial}".encode()) / 0xFFFFFFFF


class UnknownFault(KeyError):
    pass


class FaultBoard:
    def __init__(self, path: Path):
        self.catalog = yaml.safe_load(path.read_text())["faults"]
        self.state = {name: self._idle(name) for name in self.catalog}

    def _idle(self, name: str) -> dict:
        return {
            "enabled": False,
            "params": copy.deepcopy(self.catalog[name]["params"]),
            "changed_at": None,
        }

    def _entry(self, name: str) -> dict:
        if name not in self.state:
            raise UnknownFault(name)
        return self.state[name]

    def enable(self, name: str, overrides: dict | None = None) -> dict:
        entry = self._entry(name)
        unknown = set(overrides or {}) - set(entry["params"])
        if unknown:
            raise ValueError(f"unknown parameters for {name}: {sorted(unknown)}")
        entry["params"].update(overrides or {})
        entry["enabled"] = True
        entry["changed_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        return self.describe(name)

    def disable(self, name: str) -> dict:
        self._entry(name)
        self.state[name] = self._idle(name)
        self.state[name]["changed_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        return self.describe(name)

    def reset(self) -> None:
        for name in self.state:
            self.disable(name)

    def params(self, name: str) -> dict | None:
        entry = self.state[name]
        return entry["params"] if entry["enabled"] else None

    def describe(self, name: str) -> dict:
        entry = self._entry(name)
        return {
            "name": name,
            "description": self.catalog[name]["description"],
            "side": self.catalog[name]["side"],
            **entry,
        }

    def snapshot(self) -> list[dict]:
        return [self.describe(name) for name in self.state]
