import asyncio
import json
import time
from collections import defaultdict

import httpx
import psycopg
import yaml
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from psycopg_pool import AsyncConnectionPool

from provisioning.bus import make_consumer, make_producer, run_service, start_client
from provisioning.logs import EventLogger, LogShipper
from provisioning.registry import Registry
from provisioning.rules import RULES, Signal, Sources
from provisioning.settings import settings

log = EventLogger("monitor")


class IncidentBook:
    def __init__(self, pool: AsyncConnectionPool):
        self.pool = pool

    async def record(self, name: str, rule: dict, signals: list[Signal]) -> None:
        async with self.pool.connection() as conn:
            if signals:
                async with conn.cursor() as cursor:
                    await cursor.executemany(
                        """
                        INSERT INTO ops.signal_sample
                            (sampled_at, rule, scope_key, partner_id, factory_site_id, value)
                        VALUES (now(), %s, %s, %s, %s, %s)
                        """,
                        [
                            (
                                name,
                                s.scope_key,
                                s.scope.get("partner_id"),
                                s.scope.get("factory_site_id"),
                                s.value,
                            )
                            for s in signals
                        ],
                    )
            for signal in signals:
                if signal.value >= rule["threshold"]:
                    await self._touch(conn, name, rule, signal)

    async def _touch(
        self, conn: psycopg.AsyncConnection, name: str, rule: dict, signal: Signal
    ) -> None:
        cursor = await conn.execute(
            """
            UPDATE ops.incident_ticket
               SET last_seen_at = now(),
                   peak_value = GREATEST(peak_value, %s)
             WHERE category = %s AND scope_key = %s AND status = 'OPEN'
            RETURNING incident_id
            """,
            (signal.value, name, signal.scope_key),
        )
        if await cursor.fetchone():
            return
        title = rule["title"].format_map(defaultdict(lambda: "unknown", signal.scope))
        cursor = await conn.execute(
            """
            INSERT INTO ops.incident_ticket
                (category, severity, title, scope_key, scope, partner_id, factory_site_id,
                 runbook, threshold, peak_value)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING incident_id
            """,
            (
                name,
                rule["severity"],
                title,
                signal.scope_key,
                json.dumps(signal.scope),
                signal.scope.get("partner_id"),
                signal.scope.get("factory_site_id"),
                rule.get("runbook"),
                rule["threshold"],
                signal.value,
            ),
        )
        (incident_id,) = await cursor.fetchone()
        window = f" in {rule['window_seconds']}s" if "window_seconds" in rule else ""
        detail = f"signal {signal.value:g} reached threshold {rule['threshold']:g}{window}"
        await conn.execute(
            "INSERT INTO ops.incident_event (incident_id, kind, detail) VALUES (%s, 'OPENED', %s)",
            (incident_id, detail),
        )
        log.warning(
            "incident_opened",
            message=f"{incident_id} {title}: {detail}",
            incident_id=incident_id,
            category=name,
            severity=rule["severity"],
            runbook=rule.get("runbook"),
            **signal.scope,
        )

    async def resolve_cleared(self, clear_after_seconds: int) -> None:
        async with self.pool.connection() as conn:
            cursor = await conn.execute(
                """
                UPDATE ops.incident_ticket
                   SET status = 'RESOLVED', resolved_at = now()
                 WHERE status = 'OPEN'
                   AND last_seen_at < now() - make_interval(secs => %s)
                RETURNING incident_id, category, title, peak_value,
                          round(extract(epoch FROM now() - opened_at)::numeric / 60, 1)
                """,
                (clear_after_seconds,),
            )
            for incident_id, category, title, peak, minutes in await cursor.fetchall():
                detail = (
                    f"signal below threshold for {clear_after_seconds}s; "
                    f"peak {peak:g}, open {minutes} min"
                )
                await conn.execute(
                    "INSERT INTO ops.incident_event (incident_id, kind, detail) "
                    "VALUES (%s, 'RESOLVED', %s)",
                    (incident_id, detail),
                )
                log.info(
                    "incident_resolved",
                    message=f"{incident_id} {title}: {detail}",
                    incident_id=incident_id,
                    category=category,
                    duration_minutes=float(minutes),
                )

    async def prune_samples(self) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "DELETE FROM ops.signal_sample WHERE sampled_at < now() - interval '7 days'"
            )


async def main() -> None:
    config = yaml.safe_load((settings.config_dir / "detection_rules.yaml").read_text())
    registry = Registry.load(settings.config_dir / "partners.yaml")
    pool = AsyncConnectionPool(settings.postgres_dsn, min_size=1, max_size=4, open=False)
    await pool.open(wait=True, timeout=60)
    producer = make_producer("monitor")
    await start_client(producer)
    shipper = LogShipper(producer, log)
    shipper.start()
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    consumer = make_consumer(group_id=None)
    await start_client(consumer)
    book = IncidentBook(pool)
    log.info("monitor_started", rules=sorted(config["rules"]))

    cycles = 0
    try:
        async with httpx.AsyncClient(base_url=settings.elasticsearch_url, timeout=10) as es:
            sources = Sources(pool, es, admin, consumer, registry)
            while True:
                started = time.monotonic()
                for name, rule in config["rules"].items():
                    try:
                        signals = await RULES[name](sources, rule)
                        await book.record(name, rule, signals)
                    except (psycopg.Error, httpx.HTTPError, KafkaError) as exc:
                        log.error("rule_failed", rule=name, message=str(exc).strip())
                await book.resolve_cleared(config["clear_after_seconds"])
                cycles += 1
                if cycles % 240 == 0:
                    await book.prune_samples()
                elapsed = time.monotonic() - started
                await asyncio.sleep(max(config["interval_seconds"] - elapsed, 1))
    finally:
        await shipper.stop()
        await consumer.stop()
        await admin.close()
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    run_service(main)
