import asyncio
import zlib

import httpx

from provisioning.settings import settings

POLL_SECONDS = 2


class CommitAborted(Exception):
    pass


class ChaosHooks:
    def __init__(self) -> None:
        self.active: dict[str, dict] = {}

    async def poll(self) -> None:
        async with httpx.AsyncClient(base_url=settings.fault_controller_url, timeout=2) as client:
            while True:
                try:
                    response = await client.get("/faults")
                    response.raise_for_status()
                    self.active = {f["name"]: f["params"] for f in response.json() if f["enabled"]}
                except (httpx.HTTPError, ValueError):
                    self.active = {}
                await asyncio.sleep(POLL_SECONDS)

    def write_delay_seconds(self, factory_site_id: str) -> float:
        params = self.active.get("consumer_lag")
        if params and params["factory_site_id"] == factory_site_id:
            return params["write_delay_ms"] / 1000
        return 0.0

    def aborts_commit(self, event_type: str, event_id: str) -> bool:
        params = self.active.get("recon_drift")
        if not params or params["event_type"] != event_type:
            return False
        return zlib.crc32(event_id.encode()) / 0xFFFFFFFF < params["rate"]
