import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from provisioning.contract import ContractValidator
from provisioning.gateway import app
from provisioning.pii import PiiGuard
from provisioning.registry import Registry

ROOT = Path(__file__).resolve().parent.parent


class FakeProducer:
    def __init__(self):
        self.sent = []

    async def send_and_wait(self, topic, value=None, key=None, partition=None, headers=None):
        self.sent.append(
            SimpleNamespace(topic=topic, value=value, partition=partition, headers=dict(headers))
        )
        return SimpleNamespace(partition=partition, offset=len(self.sent) - 1)

    async def send(self, topic, value=None, **kwargs):
        self.sent.append(SimpleNamespace(topic=topic, value=value, headers={}))


@pytest.fixture(scope="session")
def registry() -> Registry:
    return Registry.load(ROOT / "config" / "partners.yaml")


@pytest.fixture(scope="session")
def _events() -> dict:
    return json.loads((ROOT / "tests" / "fixtures" / "events.json").read_text())


@pytest.fixture
def events(_events) -> dict:
    return copy.deepcopy(_events)


@pytest.fixture
def contract(registry) -> ContractValidator:
    return ContractValidator(ROOT / "contracts", registry, frozenset())


@pytest.fixture
def contract_v2(registry) -> ContractValidator:
    return ContractValidator(ROOT / "contracts", registry, frozenset({"apac-pearldelta"}))


@pytest.fixture
def producer(registry) -> FakeProducer:
    fake = FakeProducer()
    app.state.producer = fake
    app.state.registry = registry
    app.state.pii = PiiGuard("test-salt")
    return fake


@pytest.fixture
def client(producer) -> TestClient:
    return TestClient(app)
