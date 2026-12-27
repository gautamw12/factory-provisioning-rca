import argparse
import asyncio
import json
from collections import defaultdict

import psycopg
from psycopg.rows import dict_row

from provisioning import topics
from provisioning.bus import encode_headers, make_producer, start_client
from provisioning.contract import ContractError, ContractValidator
from provisioning.objectstore import ObjectStore
from provisioning.registry import Registry
from provisioning.settings import settings

ERROR_HEADERS = {"error_code", "error_detail", "failed_at", "raw_offset", "replayed_from"}

DLQ_QUERY = """
SELECT kafka_partition, kafka_offset, quarantine_object AS object_key
  FROM ingest.dlq_event
 WHERE replayed_at IS NULL
   AND failed_at > now() - make_interval(mins => %(minutes)s)
   AND (%(partner)s::text IS NULL OR partner_id = %(partner)s)
   AND (%(error_code)s::text IS NULL OR error_code = %(error_code)s)
 ORDER BY failed_at
"""

RECON_QUERY = """
SELECT kafka_partition, kafka_offset, archive_object AS object_key
  FROM reporting.receipt_reconciliation
 WHERE received_at > now() - make_interval(mins => %(minutes)s)
   AND recon_status IN ('MISSING', 'AUDIT_WITHOUT_LEDGER')
   AND (%(partner)s::text IS NULL OR partner_id = %(partner)s)
 ORDER BY received_at
"""


def move_key(body: dict, source: str, target: str) -> bool:
    *src_parents, src_key = source.split(".")
    *dst_parents, dst_key = target.split(".")
    node = body
    for part in src_parents:
        node = node.get(part) if isinstance(node, dict) else None
    if not isinstance(node, dict) or src_key not in node:
        return False
    value = node.pop(src_key)
    node = body
    for part in dst_parents:
        node = node.setdefault(part, {})
    node[dst_key] = value
    return True


def parse_remaps(values: list[str]) -> list[tuple[str, str]]:
    remaps = []
    for value in values:
        source, _, target = value.partition("=")
        if not source or not target:
            raise SystemExit(f"--remap expects source.path=target.path, got {value!r}")
        remaps.append((source, target))
    return remaps


def load_archived(store: ObjectStore, rows: list[dict]) -> list[dict]:
    wanted: dict[str, set] = defaultdict(set)
    for row in rows:
        wanted[row["object_key"]].add((row["kafka_partition"], row["kafka_offset"]))
    records = []
    for key, coordinates in wanted.items():
        for line in store.get_jsonl(key):
            if (line["partition"], line["offset"]) in coordinates:
                records.append(line)
    return records


async def publish(records: list[dict], source: str) -> None:
    producer = make_producer("replay")
    await start_client(producer)
    try:
        pending = []
        for record in records:
            headers = {k: v for k, v in record["headers"].items() if k not in ERROR_HEADERS}
            headers["replayed_from"] = f"{source}:{record['partition']}:{record['offset']}"
            pending.append(
                await producer.send(
                    topics.RAW,
                    value=json.dumps(record["payload"], separators=(",", ":")).encode(),
                    key=str(record["payload"].get("factory_site_id", "")).encode(),
                    partition=record["partition"],
                    headers=encode_headers(headers),
                )
            )
        await asyncio.gather(*pending)
    finally:
        await producer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m provisioning.replay",
        description="Re-publish archived events to the raw topic after a fix",
    )
    parser.add_argument("source", choices=["dlq", "recon"])
    parser.add_argument("--since-minutes", type=int, default=60)
    parser.add_argument("--partner")
    parser.add_argument("--error-code")
    parser.add_argument("--remap", action="append", default=[], metavar="SRC=DST")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    registry = Registry.load(settings.config_dir / "partners.yaml")
    contract = ContractValidator(settings.contracts_dir, registry, settings.contract_v2_partners)
    remaps = parse_remaps(args.remap)
    params = {"minutes": args.since_minutes, "partner": args.partner, "error_code": args.error_code}

    with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
        rows = conn.execute(DLQ_QUERY if args.source == "dlq" else RECON_QUERY, params).fetchall()
        if not rows:
            print("nothing to replay")
            return
        records = load_archived(ObjectStore(), rows)

        passing, failing = [], defaultdict(int)
        for record in records:
            for source, target in remaps:
                move_key(record["payload"], source, target)
            try:
                contract.validate(record["payload"], record["headers"]["partner_id"])
                passing.append(record)
            except ContractError as exc:
                failing[exc.detail] += 1

        print(f"selected {len(rows)} events, found {len(records)} in the archive")
        print(f"pass contract check: {len(passing)}")
        for detail, count in sorted(failing.items(), key=lambda item: -item[1])[:5]:
            print(f"still failing ({count}): {detail}")
        if args.dry_run or not passing:
            print("dry run, nothing published" if args.dry_run else "nothing published")
            return

        asyncio.run(publish(passing, args.source))
        if args.source == "dlq":
            conn.cursor().executemany(
                "UPDATE ingest.dlq_event SET replayed_at = now() "
                "WHERE kafka_partition = %s AND kafka_offset = %s",
                [(r["partition"], r["offset"]) for r in passing],
            )
        print(f"published {len(passing)} events to {topics.RAW}")


if __name__ == "__main__":
    main()
