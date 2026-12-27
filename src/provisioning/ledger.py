import asyncio
import json
import time
from collections import Counter

import psycopg
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from psycopg_pool import AsyncConnectionPool

from provisioning import topics
from provisioning.bus import decode_headers, make_consumer, make_producer, run_service, start_client
from provisioning.chaos import ChaosHooks, CommitAborted
from provisioning.ids import as_uuid
from provisioning.logs import EventLogger, LogShipper
from provisioning.registry import Registry
from provisioning.settings import settings

log = EventLogger("ledger-writer")

FETCH_RECORDS = 100
MAX_QUEUED_BATCHES = 2
STATS_INTERVAL = 10

AUDIT_SQL = """
INSERT INTO ledger.provisioning_audit AS a
    (event_id, event_type, device_serial, partner_id, factory_site_id, line_id,
     trace_id, idempotency_key, retry_attempt, occurred_at, received_at)
VALUES
    (%(event_id)s, %(event_type)s, %(device_serial)s, %(partner_id)s, %(factory_site_id)s,
     %(line_id)s, %(trace_id)s, %(idempotency_key)s, %(retry_attempt)s, %(occurred_at)s,
     %(received_at)s)
ON CONFLICT (event_id) DO UPDATE SET replay_count = a.replay_count + 1
RETURNING (xmax = 0) AS inserted
"""

STAGE_SQL = {
    "serial.bound": """
        INSERT INTO ledger.device_provisioning AS d
            (device_serial, partner_id, factory_site_id, line_id,
             model_code, build_stage, bound_at, bound_event_id)
        VALUES
            (%(device_serial)s, %(partner_id)s, %(factory_site_id)s, %(line_id)s,
             %(model_code)s, %(build_stage)s, %(occurred_at)s, %(event_id)s)
        ON CONFLICT (device_serial) DO UPDATE
           SET model_code = EXCLUDED.model_code,
               build_stage = EXCLUDED.build_stage,
               bound_at = EXCLUDED.bound_at,
               bound_event_id = EXCLUDED.bound_event_id,
               updated_at = clock_timestamp()
         WHERE d.bound_event_id IS NULL
        RETURNING d.device_serial
    """,
    "firmware.verified": """
        INSERT INTO ledger.device_provisioning AS d
            (device_serial, partner_id, factory_site_id, line_id,
             firmware_version, firmware_hash, firmware_result, firmware_verified_at,
             firmware_event_id)
        VALUES
            (%(device_serial)s, %(partner_id)s, %(factory_site_id)s, %(line_id)s,
             %(firmware_version)s, %(firmware_hash)s, %(firmware_result)s, %(occurred_at)s,
             %(event_id)s)
        ON CONFLICT (device_serial) DO UPDATE
           SET firmware_version = EXCLUDED.firmware_version,
               firmware_hash = EXCLUDED.firmware_hash,
               firmware_result = EXCLUDED.firmware_result,
               firmware_verified_at = EXCLUDED.firmware_verified_at,
               firmware_event_id = EXCLUDED.firmware_event_id,
               updated_at = clock_timestamp()
         WHERE d.firmware_event_id IS NULL
        RETURNING d.device_serial
    """,
    "device.activated": """
        INSERT INTO ledger.device_provisioning AS d
            (device_serial, partner_id, factory_site_id, line_id,
             network_credential_id, activation_result, activated_at, activation_event_id)
        VALUES
            (%(device_serial)s, %(partner_id)s, %(factory_site_id)s, %(line_id)s,
             %(network_credential_id)s, %(activation_result)s, %(occurred_at)s, %(event_id)s)
        ON CONFLICT (device_serial) DO UPDATE
           SET network_credential_id = EXCLUDED.network_credential_id,
               activation_result = EXCLUDED.activation_result,
               activated_at = EXCLUDED.activated_at,
               activation_event_id = EXCLUDED.activation_event_id,
               updated_at = clock_timestamp()
         WHERE d.activation_event_id IS NULL
        RETURNING d.device_serial
    """,
}

MARK_DUPLICATE_SQL = "UPDATE ledger.provisioning_audit SET outcome = %s WHERE event_id = %s"

COMPLIANCE_SQL = """
INSERT INTO ops.compliance_alert
    (detected_at, trace_id, event_id, partner_id, factory_site_id, line_id,
     field_path, pii_type, occurrences, gdpr_scope)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (trace_id, field_path, pii_type) DO NOTHING
"""


def event_params(value: bytes, headers: dict[str, str]) -> dict:
    body = json.loads(value)
    payload = body["payload"]
    metadata = body.get("metadata", {})
    return {
        "event_id": body["event_id"],
        "event_type": body["event_type"],
        "device_serial": body["device_serial"],
        "partner_id": body["partner_id"],
        "factory_site_id": body["factory_site_id"],
        "line_id": body["line_id"],
        "occurred_at": body["occurred_at"],
        "trace_id": headers["trace_id"],
        "received_at": headers["received_at"],
        "idempotency_key": headers.get("idempotency_key"),
        "retry_attempt": metadata.get("retry_attempt", 0),
        "model_code": payload.get("model_code"),
        "build_stage": payload.get("build_stage"),
        "firmware_version": payload.get("firmware_version"),
        "firmware_hash": payload.get("firmware_hash"),
        "firmware_result": payload.get("verification_result"),
        "network_credential_id": payload.get("network_credential_id"),
        "activation_result": payload.get("activation_result"),
    }


class LedgerWriter(ConsumerRebalanceListener):
    def __init__(
        self,
        registry: Registry,
        pool: AsyncConnectionPool,
        consumer: AIOKafkaConsumer,
        chaos: ChaosHooks,
    ):
        self.registry = registry
        self.pool = pool
        self.consumer = consumer
        self.chaos = chaos
        self.queues: dict[TopicPartition, asyncio.Queue] = {}
        self.workers: dict[TopicPartition, asyncio.Task] = {}
        self.stats: Counter[str] = Counter()

    async def on_partitions_revoked(self, revoked) -> None:
        for tp in revoked:
            self.queues.pop(tp, None)
            worker = self.workers.pop(tp, None)
            if worker:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

    async def on_partitions_assigned(self, assigned) -> None:
        log.info("partitions_assigned", partitions=sorted(tp.partition for tp in assigned))

    async def run(self) -> None:
        last_stats = time.monotonic()
        while True:
            batches = await self.consumer.getmany(timeout_ms=500, max_records=FETCH_RECORDS)
            for tp, messages in batches.items():
                queue = self.queues.get(tp)
                if queue is None:
                    queue = self.queues[tp] = asyncio.Queue()
                    self.workers[tp] = asyncio.create_task(self._work(tp, queue))
                queue.put_nowait(messages)
                if queue.qsize() >= MAX_QUEUED_BATCHES:
                    self.consumer.pause(tp)
            for tp in self.consumer.paused():
                queue = self.queues.get(tp)
                if queue is None or queue.empty():
                    self.consumer.resume(tp)
            for worker in self.workers.values():
                if worker.done():
                    worker.result()
            if time.monotonic() - last_stats >= STATS_INTERVAL:
                if self.stats:
                    log.info("ledger_stats", interval_seconds=STATS_INTERVAL, **self.stats)
                self.stats.clear()
                last_stats = time.monotonic()

    async def _work(self, tp: TopicPartition, queue: asyncio.Queue) -> None:
        site = self.registry.site_for_partition(tp.partition)
        site_id = site.factory_site_id if site else f"partition-{tp.partition}"
        while True:
            messages = await queue.get()
            while True:
                try:
                    await self._write(site_id, messages)
                    break
                except psycopg.OperationalError as exc:
                    log.error(
                        "ledger_write_failed",
                        message=str(exc).strip(),
                        factory_site_id=site_id,
                        kafka_partition=tp.partition,
                        first_offset=messages[0].offset,
                    )
                    await asyncio.sleep(2)
            await self.consumer.commit({tp: messages[-1].offset + 1})

    async def _write(self, site_id: str, messages: list) -> None:
        tally: Counter[str] = Counter()
        async with self.pool.connection() as conn, conn.transaction():
            delay = self.chaos.write_delay_seconds(site_id)
            if delay:
                await conn.execute("SELECT pg_sleep(%s)", (delay * len(messages),))
            for msg in messages:
                event = event_params(msg.value, decode_headers(msg.headers))
                cursor = await conn.execute(AUDIT_SQL, event)
                (first_delivery,) = await cursor.fetchone()
                try:
                    async with conn.transaction():
                        cursor = await conn.execute(STAGE_SQL[event["event_type"]], event)
                        applied = await cursor.fetchone() is not None
                        if self.chaos.aborts_commit(event["event_type"], event["event_id"]):
                            raise CommitAborted
                except CommitAborted:
                    log.debug("stage_write_rolled_back", event_id=event["event_id"])
                    continue
                if not first_delivery:
                    tally["replays"] += 1
                    if applied:
                        log.info(
                            "stage_repaired_on_replay",
                            event_id=event["event_id"],
                            event_type=event["event_type"],
                            device_serial=event["device_serial"],
                            partner_id=event["partner_id"],
                            trace_id=event["trace_id"],
                        )
                elif applied:
                    tally["committed"] += 1
                else:
                    tally["duplicates"] += 1
                    await self._mark_duplicate(conn, event)
        self.stats.update(tally)

    async def _mark_duplicate(self, conn: psycopg.AsyncConnection, event: dict) -> None:
        outcome = "DUPLICATE_SERIAL" if event["event_type"] == "serial.bound" else "DUPLICATE_STAGE"
        await conn.execute(MARK_DUPLICATE_SQL, (outcome, event["event_id"]))
        log.warning(
            "duplicate_rejected",
            message=f"{event['event_type']} for serial {event['device_serial']} already recorded "
            f"under a different event_id",
            outcome=outcome,
            event_id=event["event_id"],
            event_type=event["event_type"],
            device_serial=event["device_serial"],
            partner_id=event["partner_id"],
            factory_site_id=event["factory_site_id"],
            line_id=event["line_id"],
            trace_id=event["trace_id"],
            retry_attempt=event["retry_attempt"],
            idempotency_key_present=event["idempotency_key"] is not None,
        )


async def record_compliance_alerts(pool: AsyncConnectionPool) -> None:
    consumer = make_consumer(topics.COMPLIANCE_ALERTS, group_id="compliance-recorder")
    await start_client(consumer)
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=1000, max_records=500)
            rows = []
            for messages in batches.values():
                for msg in messages:
                    alert = json.loads(msg.value)
                    rows.extend(
                        (
                            alert["detected_at"],
                            alert["trace_id"],
                            as_uuid(alert.get("event_id")),
                            alert["partner_id"],
                            alert["factory_site_id"],
                            alert.get("line_id"),
                            finding["field_path"],
                            finding["pii_type"],
                            finding["occurrences"],
                            alert["gdpr_scope"],
                        )
                        for finding in alert["findings"]
                    )
            if rows:
                async with pool.connection() as conn, conn.cursor() as cursor:
                    await cursor.executemany(COMPLIANCE_SQL, rows)
            if batches:
                await consumer.commit()
    finally:
        await consumer.stop()


async def main() -> None:
    registry = Registry.load(settings.config_dir / "partners.yaml")
    pool = AsyncConnectionPool(settings.postgres_dsn, min_size=2, max_size=8, open=False)
    await pool.open(wait=True, timeout=60)
    producer = make_producer("ledger-writer")
    await start_client(producer)
    shipper = LogShipper(producer, log)
    shipper.start()

    chaos = ChaosHooks()
    consumer = make_consumer(group_id="ledger-writer")
    writer = LedgerWriter(registry, pool, consumer, chaos)
    consumer.subscribe([topics.VALIDATED], listener=writer)
    await start_client(consumer)
    log.info("ledger_writer_started")
    try:
        async with asyncio.TaskGroup() as group:
            group.create_task(chaos.poll())
            group.create_task(record_compliance_alerts(pool))
            group.create_task(writer.run())
    finally:
        await shipper.stop()
        await consumer.stop()
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    run_service(main)
