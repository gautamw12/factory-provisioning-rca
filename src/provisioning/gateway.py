import json
import time
import uuid
from contextlib import asynccontextmanager

from aiokafka.errors import KafkaError
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from provisioning import topics
from provisioning.auth import AuthError, verify_token
from provisioning.bus import encode_headers, make_producer, start_client
from provisioning.logs import EventLogger, LogShipper, utc_now
from provisioning.pii import PiiGuard
from provisioning.registry import Registry
from provisioning.settings import settings

log = EventLogger("gateway")


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = make_producer("gateway")
    await start_client(producer)
    shipper = LogShipper(producer, log)
    shipper.start()
    app.state.producer = producer
    app.state.registry = Registry.load(settings.config_dir / "partners.yaml")
    app.state.pii = PiiGuard(settings.pii_hash_salt)
    log.info("gateway_started")
    yield
    await shipper.stop()
    await producer.stop()


app = FastAPI(title="Provisioning webhook gateway", lifespan=lifespan)


def elapsed_ms(started: float) -> float:
    return round((time.perf_counter() - started) * 1000, 2)


def reject(status: int, code: str, message: str, trace_id: str, started: float, **context):
    log.warning(
        "webhook_rejected",
        http_status=status,
        error_code=code,
        message=message,
        trace_id=trace_id,
        latency_ms=elapsed_ms(started),
        **context,
    )
    return JSONResponse(
        {"error": {"code": code, "message": message}, "trace_id": trace_id}, status_code=status
    )


def event_context(body: dict) -> dict:
    metadata = body.get("metadata") if isinstance(body.get("metadata"), dict) else {}
    return {
        "factory_site_id": body.get("factory_site_id"),
        "line_id": body.get("line_id"),
        "device_serial": body.get("device_serial"),
        "event_id": body.get("event_id"),
        "event_type": body.get("event_type"),
        "schema_version": body.get("schema_version"),
        "retry_attempt": metadata.get("retry_attempt"),
    }


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.post("/v1/webhooks/provisioning")
async def receive(request: Request):
    started = time.perf_counter()
    trace_id = uuid.uuid4().hex
    state = request.app.state

    authorization = request.headers.get("authorization", "")
    if not authorization.lower().startswith("bearer "):
        return reject(401, "missing_token", "bearer token required", trace_id, started)
    try:
        credential = verify_token(authorization[7:].strip(), state.registry)
    except AuthError as exc:
        return reject(exc.status, exc.code, exc.message, trace_id, started, **exc.claims)

    raw = await request.body()
    try:
        body = json.loads(raw)
    except ValueError:
        body = None
    if not isinstance(body, dict):
        return reject(
            400,
            "invalid_json",
            "request body must be a JSON object",
            trace_id,
            started,
            partner_id=credential.partner_id,
        )

    context = {**event_context(body), "partner_id": credential.partner_id}
    if body.get("factory_site_id") != credential.factory_site_id:
        return reject(
            403,
            "site_scope_mismatch",
            f"credential is scoped to site {credential.factory_site_id}",
            trace_id,
            started,
            **context,
        )
    if body.get("line_id") != credential.line_id:
        return reject(
            403,
            "line_scope_mismatch",
            f"credential is scoped to line {credential.line_id}",
            trace_id,
            started,
            **context,
        )

    idempotency_key = request.headers.get("idempotency-key")
    if str(body.get("schema_version", "")).startswith("2") and not idempotency_key:
        return reject(
            400,
            "idempotency_key_required",
            "Idempotency-Key header is mandatory from contract 2.0",
            trace_id,
            started,
            **context,
        )

    body, findings = state.pii.scrub(body)
    redactions = sum(f.occurrences for f in findings)
    value = json.dumps(body, separators=(",", ":")).encode() if findings else raw
    received_at = utc_now()
    _, site = state.registry.site(credential.factory_site_id)

    try:
        record = await state.producer.send_and_wait(
            topics.RAW,
            value=value,
            key=site.factory_site_id.encode(),
            partition=site.kafka_partition,
            headers=encode_headers(
                {
                    "trace_id": trace_id,
                    "received_at": received_at,
                    "partner_id": credential.partner_id,
                    "idempotency_key": idempotency_key,
                    "pii_redactions": redactions or None,
                }
            ),
        )
    except KafkaError as exc:
        return reject(503, "broker_unavailable", str(exc), trace_id, started, **context)

    if findings:
        alert = {
            "detected_at": received_at,
            "trace_id": trace_id,
            "event_id": body.get("event_id"),
            "partner_id": credential.partner_id,
            "factory_site_id": site.factory_site_id,
            "line_id": credential.line_id,
            "gdpr_scope": site.gdpr_scope,
            "findings": [f.as_dict() for f in findings],
        }
        await state.producer.send(topics.COMPLIANCE_ALERTS, json.dumps(alert).encode())
        log.warning(
            "pii_redacted",
            message=f"masked {redactions} personal data value(s) before persisting the payload",
            trace_id=trace_id,
            gdpr_scope=site.gdpr_scope,
            pii_types=sorted({f.pii_type for f in findings}),
            fields=sorted({f.field_path for f in findings}),
            **context,
        )

    log.info(
        "webhook_accepted",
        http_status=200,
        trace_id=trace_id,
        latency_ms=elapsed_ms(started),
        idempotency_key_present=idempotency_key is not None,
        kafka_partition=record.partition,
        kafka_offset=record.offset,
        pii_redactions=redactions or None,
        **context,
    )
    return JSONResponse(
        {"status": "accepted", "event_id": body.get("event_id"), "trace_id": trace_id}
    )
