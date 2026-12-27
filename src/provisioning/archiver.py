import asyncio
import json
import time
from collections import defaultdict

from psycopg_pool import AsyncConnectionPool

from provisioning import topics
from provisioning.bus import decode_headers, make_consumer, make_producer, run_service, start_client
from provisioning.ids import as_uuid
from provisioning.logs import EventLogger, LogShipper
from provisioning.objectstore import ObjectStore
from provisioning.registry import Registry
from provisioning.settings import settings

log = EventLogger("archiver")

FLUSH_SECONDS = 5
FLUSH_RECORDS = 2000
PREFIX = {topics.RAW: "raw", topics.DLQ: "quarantine"}

RECEIPT_SQL = """
INSERT INTO ingest.webhook_receipt
    (kafka_partition, kafka_offset, event_id, trace_id, partner_id, factory_site_id, line_id,
     device_serial, event_type, schema_version, idempotency_key, retry_attempt, pii_redactions,
     replayed_from, received_at, archive_object)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""

DLQ_SQL = """
INSERT INTO ingest.dlq_event
    (kafka_partition, kafka_offset, event_id, trace_id, partner_id, factory_site_id, line_id,
     device_serial, event_type, error_code, error_detail, failed_at, quarantine_object)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""


def text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def parse_payload(value: bytes) -> dict:
    try:
        payload = json.loads(value)
    except ValueError:
        return {"_unparseable": value.decode(errors="replace")}
    return payload if isinstance(payload, dict) else {"_unparseable": payload}


def receipt_row(msg, headers: dict, payload: dict, key: str) -> tuple:
    metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    retry = metadata.get("retry_attempt")
    return (
        msg.partition,
        msg.offset,
        as_uuid(payload.get("event_id")),
        headers["trace_id"],
        headers["partner_id"],
        text(payload.get("factory_site_id")),
        text(payload.get("line_id")),
        text(payload.get("device_serial")),
        text(payload.get("event_type")),
        text(payload.get("schema_version")),
        headers.get("idempotency_key"),
        retry if isinstance(retry, int) else None,
        int(headers.get("pii_redactions", 0)),
        headers.get("replayed_from"),
        headers["received_at"],
        key,
    )


def dlq_row(msg, headers: dict, payload: dict, key: str) -> tuple:
    return (
        msg.partition,
        msg.offset,
        as_uuid(payload.get("event_id")),
        headers["trace_id"],
        headers["partner_id"],
        text(payload.get("factory_site_id")),
        text(payload.get("line_id")),
        text(payload.get("device_serial")),
        text(payload.get("event_type")),
        headers["error_code"],
        headers.get("error_detail"),
        headers["failed_at"],
        key,
    )


class Archiver:
    def __init__(self, registry: Registry, store: ObjectStore, pool: AsyncConnectionPool):
        self.registry = registry
        self.store = store
        self.pool = pool

    def object_key(self, topic: str, headers: dict, partition: int, first_offset: int) -> str:
        partner = self.registry.partner(headers["partner_id"])
        region = partner.region if partner else "UNKNOWN"
        return (
            f"{PREFIX[topic]}/dt={headers['received_at'][:10]}/region={region}"
            f"/partner_id={headers['partner_id']}/p{partition}-{first_offset:012d}.jsonl.gz"
        )

    async def flush(self, records: list) -> None:
        groups: dict[tuple, list] = defaultdict(list)
        for msg in records:
            headers = decode_headers(msg.headers)
            group = (msg.topic, headers["received_at"][:10], headers["partner_id"], msg.partition)
            groups[group].append((msg, headers, parse_payload(msg.value)))

        receipts, dead_letters = [], []
        for (topic, _, _, partition), items in groups.items():
            first_msg, first_headers, _ = items[0]
            key = self.object_key(topic, first_headers, partition, first_msg.offset)
            lines = [
                {"partition": m.partition, "offset": m.offset, "headers": h, "payload": p}
                for m, h, p in items
            ]
            await asyncio.to_thread(self.store.put_jsonl, key, lines)
            for msg, headers, payload in items:
                if topic == topics.RAW:
                    receipts.append(receipt_row(msg, headers, payload, key))
                else:
                    dead_letters.append(dlq_row(msg, headers, payload, key))

        async with self.pool.connection() as conn, conn.cursor() as cursor:
            if receipts:
                await cursor.executemany(RECEIPT_SQL, receipts)
            if dead_letters:
                await cursor.executemany(DLQ_SQL, dead_letters)
        log.debug("archive_flushed", objects=len(groups), receipts=len(receipts))
        if dead_letters:
            log.info("quarantine_written", events=len(dead_letters))


async def main() -> None:
    registry = Registry.load(settings.config_dir / "partners.yaml")
    store = ObjectStore()
    await asyncio.to_thread(store.ensure_bucket)
    pool = AsyncConnectionPool(settings.postgres_dsn, min_size=1, max_size=4, open=False)
    await pool.open(wait=True, timeout=60)
    producer = make_producer("archiver")
    await start_client(producer)
    shipper = LogShipper(producer, log)
    shipper.start()
    consumer = make_consumer(topics.RAW, topics.DLQ, group_id="archiver")
    await start_client(consumer)
    archiver = Archiver(registry, store, pool)
    log.info("archiver_started", bucket=store.bucket)

    pending: list = []
    last_flush = time.monotonic()
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=1000, max_records=1000)
            for messages in batches.values():
                pending.extend(messages)
            due = time.monotonic() - last_flush >= FLUSH_SECONDS
            if pending and (due or len(pending) >= FLUSH_RECORDS):
                await archiver.flush(pending)
                await consumer.commit()
                pending.clear()
                last_flush = time.monotonic()
    finally:
        await shipper.stop()
        await consumer.stop()
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    run_service(main)
