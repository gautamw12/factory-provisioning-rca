import asyncio
import json
from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

import httpx
import psycopg
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient
from mcp.server.mcpserver.exceptions import ToolError
from psycopg.rows import dict_row

from provisioning import topics
from provisioning.settings import settings
from triage_mcp.sqlguard import read_only_statement


def jsonable(value):
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [jsonable(v) for v in value]
    return value


async def fetch(sql: str, params: tuple | dict = (), max_rows: int = 200) -> dict:
    async with await psycopg.AsyncConnection.connect(
        settings.postgres_ro_dsn, autocommit=True, row_factory=dict_row
    ) as conn:
        cursor = await conn.execute(sql, params)
        rows = await cursor.fetchmany(max_rows + 1)
    return {
        "row_count": min(len(rows), max_rows),
        "truncated": len(rows) > max_rows,
        "rows": jsonable(rows[:max_rows]),
    }


async def fetch_rows(sql: str, params: tuple | dict = (), max_rows: int = 200) -> list[dict]:
    return (await fetch(sql, params, max_rows))["rows"]


async def run_user_sql(sql: str, max_rows: int) -> dict:
    statement = read_only_statement(sql)
    return await fetch(statement, max_rows=max(1, min(max_rows, 500)))


async def es_search(body: dict) -> dict:
    async with httpx.AsyncClient(base_url=settings.elasticsearch_url, timeout=15) as client:
        response = await client.post(
            f"/{topics.LOG_INDEX_PREFIX}-*/_search",
            params={"ignore_unavailable": "true", "allow_no_indices": "true"},
            json=body,
        )
    if response.status_code >= 400:
        reason = response.json().get("error", {}).get("root_cause", [{}])[0].get("reason")
        raise ToolError(f"log search rejected: {reason or response.text[:300]}")
    return response.json()


def log_hits(result: dict) -> list[dict]:
    return [hit["_source"] for hit in result.get("hits", {}).get("hits", [])]


async def group_lag(group: str) -> list[dict]:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        committed = await admin.list_consumer_group_offsets(group)
    finally:
        await admin.close()
    if not committed:
        return []
    consumer = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap)
    await consumer.start()
    try:
        end_offsets = await consumer.end_offsets(list(committed))
    finally:
        await consumer.stop()
    return [
        {
            "topic": tp.topic,
            "partition": tp.partition,
            "committed_offset": meta.offset,
            "end_offset": end_offsets[tp],
            "lag": max(end_offsets[tp] - meta.offset, 0),
        }
        for tp, meta in sorted(committed.items())
    ]


async def tail_topic(topic: str, per_partition: int, timeout: float = 5.0) -> list[dict]:
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=settings.kafka_bootstrap, group_id=None, enable_auto_commit=False
    )
    await consumer.start()
    try:
        partitions = sorted(consumer.assignment())
        start_offsets = await consumer.beginning_offsets(partitions)
        end_offsets = await consumer.end_offsets(partitions)
        remaining = {}
        for tp in partitions:
            first = max(end_offsets[tp] - per_partition, start_offsets[tp])
            consumer.seek(tp, first)
            if end_offsets[tp] > first:
                remaining[tp] = end_offsets[tp]

        records = []
        deadline = asyncio.get_running_loop().time() + timeout
        while remaining and asyncio.get_running_loop().time() < deadline:
            batches = await consumer.getmany(*remaining, timeout_ms=500)
            for tp, messages in batches.items():
                for msg in messages:
                    records.append(
                        {
                            "partition": msg.partition,
                            "offset": msg.offset,
                            "headers": {k: v.decode() for k, v in msg.headers},
                            "payload": _decode(msg.value),
                        }
                    )
                    if msg.offset + 1 >= remaining.get(tp, 0):
                        remaining.pop(tp, None)
        return records
    finally:
        await consumer.stop()


def _decode(value: bytes):
    try:
        return json.loads(value)
    except ValueError:
        return value.decode(errors="replace")
