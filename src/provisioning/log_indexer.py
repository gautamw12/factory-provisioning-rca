import asyncio
import json

import httpx

from provisioning import topics
from provisioning.bus import make_consumer, run_service, start_client
from provisioning.logs import EventLogger
from provisioning.settings import settings

log = EventLogger("log-indexer")

INDEX_TEMPLATE = {
    "index_patterns": [f"{topics.LOG_INDEX_PREFIX}-*"],
    "template": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "dynamic_templates": [
                {
                    "strings_as_keywords": {
                        "match_mapping_type": "string",
                        "mapping": {"type": "keyword", "ignore_above": 1024},
                    }
                }
            ],
            "properties": {
                "@timestamp": {"type": "date"},
                "ts": {"type": "date"},
                "message": {"type": "text"},
                "error_detail": {
                    "type": "text",
                    "fields": {"keyword": {"type": "keyword", "ignore_above": 1024}},
                },
                "http_status": {"type": "integer"},
                "latency_ms": {"type": "float"},
            },
        },
    },
}


def bulk_body(messages: list) -> str:
    lines = []
    for msg in messages:
        try:
            doc = json.loads(msg.value)
        except ValueError:
            continue
        doc["@timestamp"] = doc["ts"]
        index = f"{topics.LOG_INDEX_PREFIX}-{doc['ts'][:10].replace('-', '.')}"
        lines.append(json.dumps({"index": {"_index": index}}))
        lines.append(json.dumps(doc))
    return "\n".join(lines) + "\n" if lines else ""


async def index(es: httpx.AsyncClient, body: str) -> None:
    while True:
        try:
            response = await es.post(
                "/_bulk", content=body, headers={"Content-Type": "application/x-ndjson"}
            )
            response.raise_for_status()
            result = response.json()
            if result["errors"]:
                failed = [i["index"] for i in result["items"] if i["index"].get("error")]
                log.error("bulk_items_rejected", rejected=len(failed), sample=failed[0]["error"])
            return
        except httpx.HTTPError as exc:
            log.error("bulk_index_failed", message=str(exc))
            await asyncio.sleep(3)


async def main() -> None:
    async with httpx.AsyncClient(base_url=settings.elasticsearch_url, timeout=15) as es:
        response = await es.put(f"/_index_template/{topics.LOG_INDEX_PREFIX}", json=INDEX_TEMPLATE)
        response.raise_for_status()
        consumer = make_consumer(topics.PLATFORM_LOGS, group_id="log-indexer")
        await start_client(consumer)
        log.info("log_indexer_started")
        try:
            while True:
                batches = await consumer.getmany(timeout_ms=1000, max_records=2000)
                messages = [msg for partition in batches.values() for msg in partition]
                body = bulk_body(messages)
                if body:
                    await index(es, body)
                if messages:
                    await consumer.commit()
        finally:
            await consumer.stop()


if __name__ == "__main__":
    run_service(main)
