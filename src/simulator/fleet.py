import asyncio
import json
import logging
import random
import time
from collections import Counter

import httpx

from provisioning.auth import issue_token
from provisioning.registry import Line, Partner, Registry, Site
from simulator import payloads
from simulator.faults import FaultBoard, roll

log = logging.getLogger("simulator")

FIRMWARE_FAIL_RATE = 0.015
BENIGN_RETRY_RATE = 0.003
BENIGN_NOTE_RATE = 0.04
SHIFT_SECONDS = 8 * 3600
OUTBOX_LIMIT = 20000


class LineAgent:
    def __init__(self, fleet: "Fleet", partner: Partner, site: Site, line: Line):
        self.fleet = fleet
        self.partner = partner
        self.site = site
        self.line = line
        self.rng = random.Random(f"{fleet.seed}:{site.factory_site_id}:{line.line_id}")
        self.sequence = 0
        self.token = ""
        self.token_expires = 0.0
        self.stale_token: str | None = None
        self.neighbour_token: str | None = None
        self.outbox: list[dict] = []
        self.flushing = False

    def next_serial(self) -> str:
        self.sequence += 1
        prefix = f"{self.site.factory_site_id[:2]}{self.line.line_id[-1]}{self.fleet.boot_code}"
        return prefix + payloads.base34(self.sequence, 6)

    def ramp(self) -> float:
        lag = self.fleet.board.params("consumer_lag")
        if lag and lag["factory_site_id"] == self.site.factory_site_id:
            return lag["ramp_factor"]
        return 1.0

    def credential_fault(self) -> dict | None:
        fault = self.fleet.board.params("expired_credential")
        if (
            fault
            and fault["factory_site_id"] == self.site.factory_site_id
            and fault["line_id"] == self.line.line_id
        ):
            return fault
        return None

    def bearer(self, event: dict) -> str:
        now = time.time()
        fault = self.credential_fault()
        if fault:
            if roll(event["event_id"], "fallback") < fault["fallback_probability"]:
                return self._neighbour()
            if self.stale_token is None:
                self.stale_token = issue_token(
                    self.partner,
                    self.site.factory_site_id,
                    self.line.line_id,
                    ttl_seconds=SHIFT_SECONDS,
                    issued_at=now - SHIFT_SECONDS - 5,
                )
            return self.stale_token
        self.stale_token = None
        if now > self.token_expires - 300:
            self.token = issue_token(self.partner, self.site.factory_site_id, self.line.line_id)
            self.token_expires = now + 3600
        return self.token

    def _neighbour(self) -> str:
        if self.neighbour_token is None:
            other = next(
                (ln for ln in self.site.lines if ln.line_id != self.line.line_id), self.line
            )
            self.neighbour_token = issue_token(
                self.partner, self.site.factory_site_id, other.line_id, ttl_seconds=SHIFT_SECONDS
            )
        return self.neighbour_token

    def notes(self, serial: str, event_type: str, rng: random.Random) -> str | None:
        leak = self.fleet.board.params("pii_leak")
        if leak and leak["partner_id"] == self.partner.partner_id:
            if roll(f"{serial}:{event_type}", "pii") < leak["probability"]:
                return payloads.pii_note(rng, self.partner)
        if roll(f"{serial}:{event_type}", "note") < BENIGN_NOTE_RATE:
            return rng.choice(payloads.BENIGN_NOTES)
        return None

    def event(self, serial: str, event_type: str, payload: dict, rng: random.Random) -> dict:
        return payloads.envelope(
            self.partner,
            self.site,
            self.line,
            serial,
            event_type,
            payload,
            self.notes(serial, event_type, rng),
        )

    async def post(self, event: dict, idempotent: bool = True) -> None:
        headers = {
            "Authorization": f"Bearer {self.bearer(event)}",
            "Content-Type": "application/json",
        }
        if idempotent:
            headers["Idempotency-Key"] = event["event_id"]
        try:
            response = await self.fleet.http.post(
                self.fleet.webhook_url, content=json.dumps(event), headers=headers
            )
            status = str(response.status_code)
        except httpx.HTTPError:
            status = "transport_error"
        self.fleet.responses[(self.partner.partner_id, status)] += 1
        if status in ("401", "403") and len(self.outbox) < OUTBOX_LIMIT:
            self.outbox.append(event)

    async def flush_outbox(self) -> None:
        self.flushing = True
        try:
            backlog, self.outbox = self.outbox, []
            log.info(
                "%s %s resending %d events rejected while the credential was invalid",
                self.site.factory_site_id,
                self.line.line_id,
                len(backlog),
            )
            for event in backlog:
                await self.post(event)
                await asyncio.sleep(0.01)
        finally:
            self.flushing = False

    async def rebind_after_timeout(self, original: dict, delay: float, rng: random.Random) -> None:
        await asyncio.sleep(delay + rng.uniform(-0.4, 0.4))
        retry = self.event(original["device_serial"], "serial.bound", original["payload"], rng)
        retry["metadata"]["retry_attempt"] = 1
        await self.post(retry, idempotent=False)

    async def resend(self, event: dict) -> None:
        await asyncio.sleep(1.0)
        await self.post(event)

    async def build_device(self, serial: str) -> None:
        rng = random.Random(serial)
        partner_id = self.partner.partner_id
        board = self.fleet.board

        bound = self.event(serial, "serial.bound", payloads.serial_bound(self.line), rng)
        await self.post(bound)
        duplicate = board.params("duplicate_serial")
        if (
            duplicate
            and duplicate["partner_id"] == partner_id
            and roll(serial, "duplicate") < duplicate["probability"]
        ):
            self.fleet.spawn(
                self.rebind_after_timeout(bound, duplicate["retry_delay_seconds"], rng)
            )
        elif roll(serial, "benign-retry") < BENIGN_RETRY_RATE:
            self.fleet.spawn(self.resend(bound))

        await asyncio.sleep(rng.uniform(0.3, 0.9))
        passed = roll(serial, "firmware") >= FIRMWARE_FAIL_RATE
        drift = board.params("schema_drift")
        drifted = bool(drift and drift["partner_id"] == partner_id)
        firmware = payloads.firmware_verified(self.line, passed, drifted)
        await self.post(self.event(serial, "firmware.verified", firmware, rng))
        if not passed:
            return

        await asyncio.sleep(rng.uniform(0.3, 0.9))
        await self.post(self.event(serial, "device.activated", payloads.device_activated(rng), rng))
        self.fleet.devices[partner_id] += 1

    async def run(self) -> None:
        while True:
            rate = self.line.devices_per_sec * self.fleet.rate * self.ramp()
            await asyncio.sleep(self.rng.expovariate(rate))
            self.fleet.spawn(self.build_device(self.next_serial()))
            if self.outbox and not self.flushing and not self.credential_fault():
                self.fleet.spawn(self.flush_outbox())


class Fleet:
    def __init__(
        self,
        registry: Registry,
        board: FaultBoard,
        http: httpx.AsyncClient,
        gateway_url: str,
        rate: float,
        seed: int,
    ):
        self.registry = registry
        self.board = board
        self.http = http
        self.webhook_url = f"{gateway_url}/v1/webhooks/provisioning"
        self.rate = rate
        self.seed = seed
        self.boot_code = payloads.base34(int(time.time() // 60), 3)
        self.responses: Counter[tuple[str, str]] = Counter()
        self.devices: Counter[str] = Counter()
        self.tasks: set[asyncio.Task] = set()
        self.started_at = time.time()

    def spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception():
            log.error("simulator task failed", exc_info=task.exception())

    def start(self) -> None:
        for partner, site in self.registry.all_sites():
            for line in site.lines:
                self.spawn(LineAgent(self, partner, site, line).run())

    async def stop(self) -> None:
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def stats(self) -> dict:
        by_partner: dict[str, dict] = {}
        for (partner_id, status), count in sorted(self.responses.items()):
            by_partner.setdefault(partner_id, {"responses": {}, "devices_completed": 0})
            by_partner[partner_id]["responses"][status] = count
        for partner_id, count in self.devices.items():
            by_partner.setdefault(partner_id, {"responses": {}})["devices_completed"] = count
        total = sum(self.responses.values())
        uptime = time.time() - self.started_at
        return {
            "uptime_seconds": round(uptime),
            "events_sent": total,
            "events_per_second": round(total / uptime, 1) if uptime else 0,
            "partners": by_partner,
        }
