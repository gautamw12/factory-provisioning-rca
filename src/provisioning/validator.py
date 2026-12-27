import asyncio
import json
import time
from collections import Counter

from provisioning import topics
from provisioning.bus import (
    decode_headers,
    encode_headers,
    make_consumer,
    make_producer,
    run_service,
    start_client,
)
from provisioning.contract import ContractError, ContractValidator
from provisioning.logs import EventLogger, LogShipper, utc_now
from provisioning.registry import Registry
from provisioning.settings import settings

log = EventLogger("validator")
STATS_INTERVAL = 10


def check(contract: ContractValidator, value: bytes, partner_id: str) -> tuple[dict, dict]:
    try:
        body = json.loads(value)
    except ValueError as exc:
        raise ContractError("SCHEMA_VIOLATION", "payload is not valid JSON") from exc
    if not isinstance(body, dict):
        raise ContractError("SCHEMA_VIOLATION", "payload is not a JSON object")
    return body, contract.validate(body, partner_id)


async def main() -> None:
    registry = Registry.load(settings.config_dir / "partners.yaml")
    contract = ContractValidator(settings.contracts_dir, registry, settings.contract_v2_partners)
    consumer = make_consumer(topics.RAW, group_id="validator")
    producer = make_producer("validator")
    await start_client(producer)
    await start_client(consumer)
    shipper = LogShipper(producer, log)
    shipper.start()
    log.info("validator_started", v2_partners=sorted(settings.contract_v2_partners))

    stats: Counter[str] = Counter()
    last_stats = time.monotonic()
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=500, max_records=500)
            pending = []
            for messages in batches.values():
                for msg in messages:
                    headers = decode_headers(msg.headers)
                    partner_id = headers.get("partner_id", "")
                    try:
                        body, canonical = check(contract, msg.value, partner_id)
                    except ContractError as exc:
                        stats["dlq"] += 1
                        pending.append(
                            await producer.send(
                                topics.DLQ,
                                value=msg.value,
                                key=msg.key,
                                partition=msg.partition,
                                headers=list(msg.headers)
                                + encode_headers(
                                    {
                                        "error_code": exc.code,
                                        "error_detail": exc.detail,
                                        "failed_at": utc_now(),
                                        "raw_offset": msg.offset,
                                    }
                                ),
                            )
                        )
                        log_dead_letter(msg, headers, exc)
                        continue
                    stats["validated"] += 1
                    value = msg.value if canonical is body else json.dumps(canonical).encode()
                    pending.append(
                        await producer.send(
                            topics.VALIDATED,
                            value=value,
                            key=msg.key,
                            partition=msg.partition,
                            headers=list(msg.headers),
                        )
                    )
            if pending:
                await asyncio.gather(*pending)
                await consumer.commit()
            if time.monotonic() - last_stats >= STATS_INTERVAL:
                if stats:
                    log.info("validator_stats", interval_seconds=STATS_INTERVAL, **stats)
                stats.clear()
                last_stats = time.monotonic()
    finally:
        await shipper.stop()
        await consumer.stop()
        await producer.stop()


def log_dead_letter(msg, headers: dict[str, str], exc: ContractError) -> None:
    try:
        body = json.loads(msg.value)
    except ValueError:
        body = {}
    if not isinstance(body, dict):
        body = {}
    log.error(
        "routed_to_dlq",
        message=f"{body.get('event_type', 'event')} from {headers.get('partner_id')} "
        f"failed contract check: {exc.detail}",
        error_code=exc.code,
        error_detail=exc.detail,
        trace_id=headers.get("trace_id"),
        partner_id=headers.get("partner_id"),
        factory_site_id=body.get("factory_site_id"),
        line_id=body.get("line_id"),
        device_serial=body.get("device_serial"),
        event_id=body.get("event_id"),
        event_type=body.get("event_type"),
        schema_version=body.get("schema_version"),
        kafka_partition=msg.partition,
        raw_offset=msg.offset,
    )


if __name__ == "__main__":
    run_service(main)
