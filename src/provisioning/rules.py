from dataclasses import dataclass

import httpx
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from provisioning import topics
from provisioning.registry import Registry

LEDGER_GROUP = "ledger-writer"


@dataclass(frozen=True)
class Signal:
    scope: dict[str, str]
    value: float

    @property
    def scope_key(self) -> str:
        return "/".join(f"{k}={v}" for k, v in self.scope.items())


@dataclass
class Sources:
    pool: AsyncConnectionPool
    es: httpx.AsyncClient
    admin: AIOKafkaAdminClient
    consumer: AIOKafkaConsumer
    registry: Registry

    async def query(self, sql: str, params: tuple = ()) -> list[dict]:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(sql, params)
            return await cursor.fetchall()


async def duplicate_serial(src: Sources, rule: dict) -> list[Signal]:
    rows = await src.query(
        """
        SELECT partner_id, factory_site_id, count(*) AS value
          FROM ledger.provisioning_audit
         WHERE outcome = 'DUPLICATE_SERIAL'
           AND recorded_at > now() - make_interval(secs => %s)
         GROUP BY partner_id, factory_site_id
        """,
        (rule["window_seconds"],),
    )
    return [
        Signal({"partner_id": r["partner_id"], "factory_site_id": r["factory_site_id"]}, r["value"])
        for r in rows
    ]


async def auth_failure_burst(src: Sources, rule: dict) -> list[Signal]:
    keys = ("partner_id", "factory_site_id", "line_id")
    response = await src.es.post(
        f"/{topics.LOG_INDEX_PREFIX}-*/_search",
        params={"ignore_unavailable": "true", "allow_no_indices": "true"},
        json={
            "size": 0,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"service": "gateway"}},
                        {"terms": {"http_status": [401, 403]}},
                        {"range": {"@timestamp": {"gte": f"now-{rule['window_seconds']}s"}}},
                    ]
                }
            },
            "aggs": {
                "scope": {
                    "composite": {
                        "size": 200,
                        "sources": [{k: {"terms": {"field": k}}} for k in keys],
                    }
                }
            },
        },
    )
    response.raise_for_status()
    buckets = response.json().get("aggregations", {}).get("scope", {}).get("buckets", [])
    return [Signal(dict(b["key"]), b["doc_count"]) for b in buckets]


async def dlq_spike(src: Sources, rule: dict) -> list[Signal]:
    rows = await src.query(
        """
        SELECT partner_id, error_code, count(*) AS value
          FROM ingest.dlq_event
         WHERE failed_at > now() - make_interval(secs => %s)
           AND replayed_at IS NULL
         GROUP BY partner_id, error_code
        """,
        (rule["window_seconds"],),
    )
    return [
        Signal({"partner_id": r["partner_id"], "error_code": r["error_code"]}, r["value"])
        for r in rows
    ]


async def consumer_lag(src: Sources, rule: dict) -> list[Signal]:
    committed = await src.admin.list_consumer_group_offsets(LEDGER_GROUP)
    partitions = [tp for tp in committed if tp.topic == topics.VALIDATED]
    if not partitions:
        return []
    end_offsets = await src.consumer.end_offsets(partitions)
    signals = []
    for tp in partitions:
        site = src.registry.site_for_partition(tp.partition)
        if site is None:
            continue
        partner, _ = src.registry.site(site.factory_site_id)
        lag = max(end_offsets[tp] - committed[tp].offset, 0)
        signals.append(
            Signal({"partner_id": partner.partner_id, "factory_site_id": site.factory_site_id}, lag)
        )
    return signals


async def pii_leak(src: Sources, rule: dict) -> list[Signal]:
    rows = await src.query(
        """
        SELECT partner_id, factory_site_id, sum(occurrences) AS value
          FROM ops.compliance_alert
         WHERE detected_at > now() - make_interval(secs => %s)
         GROUP BY partner_id, factory_site_id
        """,
        (rule["window_seconds"],),
    )
    return [
        Signal({"partner_id": r["partner_id"], "factory_site_id": r["factory_site_id"]}, r["value"])
        for r in rows
    ]


async def reconciliation_gap(src: Sources, rule: dict) -> list[Signal]:
    rows = await src.query(
        """
        SELECT partner_id, count(*) AS value
          FROM reporting.receipt_reconciliation
         WHERE received_at > now() - make_interval(secs => %s)
           AND recon_status IN ('MISSING', 'AUDIT_WITHOUT_LEDGER')
         GROUP BY partner_id
        """,
        (rule["window_seconds"],),
    )
    return [Signal({"partner_id": r["partner_id"]}, r["value"]) for r in rows]


RULES = {
    "duplicate_serial": duplicate_serial,
    "auth_failure_burst": auth_failure_burst,
    "dlq_spike": dlq_spike,
    "consumer_lag": consumer_lag,
    "pii_leak": pii_leak,
    "reconciliation_gap": reconciliation_gap,
}
