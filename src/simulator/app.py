import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import Body, FastAPI, HTTPException

from provisioning.registry import Registry
from provisioning.settings import settings
from simulator.faults import FaultBoard, UnknownFault
from simulator.fleet import Fleet

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("simulator")

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080").rstrip("/")


async def wait_for_gateway(http: httpx.AsyncClient) -> None:
    for _ in range(60):
        try:
            response = await http.get(f"{GATEWAY_URL}/healthz")
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(2)
    raise RuntimeError(f"gateway at {GATEWAY_URL} did not become healthy")


@asynccontextmanager
async def lifespan(app: FastAPI):
    registry = Registry.load(settings.config_dir / "partners.yaml")
    board = FaultBoard(settings.config_dir / "faults.yaml")
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(timeout=5.0, limits=limits) as http:
        await wait_for_gateway(http)
        fleet = Fleet(
            registry,
            board,
            http,
            GATEWAY_URL,
            rate=float(os.environ.get("SIM_RATE", "1.0")),
            seed=int(os.environ.get("SIM_SEED", "20261")),
        )
        fleet.start()
        app.state.board = board
        app.state.fleet = fleet
        lines = sum(len(site.lines) for _, site in registry.all_sites())
        log.info("fleet started: %d lines at rate x%.1f", lines, fleet.rate)
        yield
        await fleet.stop()


app = FastAPI(title="Partner simulator and fault controller", lifespan=lifespan)


@app.get("/faults")
async def list_faults():
    return app.state.board.snapshot()


@app.post("/faults/reset")
async def reset_faults():
    app.state.board.reset()
    log.info("all faults disabled")
    return app.state.board.snapshot()


@app.post("/faults/{name}/enable")
async def enable_fault(name: str, overrides: Annotated[dict | None, Body()] = None):
    try:
        fault = app.state.board.enable(name, overrides)
    except UnknownFault:
        raise HTTPException(404, f"unknown fault {name}") from None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    log.info("fault enabled: %s %s", name, fault["params"])
    return fault


@app.post("/faults/{name}/disable")
async def disable_fault(name: str):
    try:
        fault = app.state.board.disable(name)
    except UnknownFault:
        raise HTTPException(404, f"unknown fault {name}") from None
    log.info("fault disabled: %s", name)
    return fault


@app.get("/stats")
async def stats():
    return app.state.fleet.stats()
