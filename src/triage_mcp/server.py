import json
import os
from pathlib import Path

import psycopg
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from provisioning import topics
from provisioning.registry import Registry
from provisioning.settings import settings
from triage_mcp import backends
from triage_mcp.sqlguard import RejectedQuery

SQL_DIR = Path(os.environ.get("INVESTIGATION_SQL_DIR", "sql"))
READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)

INSTRUCTIONS = """\
Read-only investigation tools for a factory device-provisioning pipeline.
Partners post webhooks to a gateway; events flow through Kafka (raw, validated, DLQ)
into a PostgreSQL ledger, with raw payloads archived to object storage and service
logs indexed for search.

Start from list_incidents or get_incident, read the linked runbook resource, then
confirm the hypothesis in a second system before naming a root cause: logs for what
the services saw, SQL for what was committed, the DLQ and consumer lag for what is
stuck in between. Nothing here can change data.
"""

mcp = MCPServer(
    "provisioning-triage",
    title="Provisioning incident triage",
    version="0.1.0",
    instructions=INSTRUCTIONS,
    log_level="WARNING",
)


def registry() -> Registry:
    return Registry.load(settings.config_dir / "partners.yaml")


def site_for_partition(partition: int) -> str | None:
    site = registry().site_for_partition(partition)
    return site.factory_site_id if site else None


def clamp(value: int, low: int, high: int) -> int:
    return max(low, min(value, high))


@mcp.tool(
    title="List incidents",
    description="Incident tickets opened by the monitor, newest first. "
    "status is one of open, resolved, all.",
    annotations=READ_ONLY,
)
async def list_incidents(status: str = "open", limit: int = 20) -> dict:
    wanted = {"open": ["OPEN"], "resolved": ["RESOLVED"]}.get(status.lower(), ["OPEN", "RESOLVED"])
    return await backends.fetch(
        """
        SELECT incident_id, category, severity, status, title, partner_id, factory_site_id,
               opened_at, resolved_at, duration_minutes, peak_value, threshold, runbook
          FROM reporting.incident_summary
         WHERE status = ANY(%s)
         ORDER BY opened_at DESC
        """,
        (wanted,),
        max_rows=clamp(limit, 1, 100),
    )


@mcp.tool(
    title="Get incident",
    description="One incident with its scope, timeline, recent signal values and the "
    "runbook resource URI to read next.",
    annotations=READ_ONLY,
)
async def get_incident(incident_id: str) -> dict:
    tickets = await backends.fetch_rows(
        "SELECT * FROM ops.incident_ticket WHERE incident_id = %s", (incident_id,)
    )
    if not tickets:
        raise ToolError(f"no incident {incident_id}")
    ticket = tickets[0]
    timeline = await backends.fetch_rows(
        "SELECT at, kind, detail FROM ops.incident_event WHERE incident_id = %s ORDER BY at",
        (incident_id,),
    )
    signal = await backends.fetch_rows(
        """
        SELECT sampled_at, value
          FROM ops.signal_sample
         WHERE rule = %s
           AND scope_key = %s
           AND sampled_at >= %s::timestamptz - interval '2 minutes'
         ORDER BY sampled_at DESC
        """,
        (ticket["category"], ticket["scope_key"], ticket["opened_at"]),
        max_rows=40,
    )
    return {
        "incident": ticket,
        "timeline": timeline,
        "signal": signal,
        "runbook_uri": f"runbook://{ticket['runbook']}" if ticket["runbook"] else None,
    }


@mcp.tool(
    title="Run SQL",
    description="Run one read-only SQL statement (SELECT, WITH, EXPLAIN) against the "
    "operational database. Schemas: ref, ingest, ledger, ops, reporting. Read the "
    "schema://tables resource for columns. Results are capped at max_rows.",
    annotations=READ_ONLY,
)
async def run_sql(query: str, max_rows: int = 100) -> dict:
    try:
        return await backends.run_user_sql(query, max_rows)
    except RejectedQuery as exc:
        raise ToolError(str(exc)) from None
    except psycopg.Error as exc:
        raise ToolError(f"database rejected the query: {str(exc).strip()}") from None


@mcp.tool(
    title="Search logs",
    description="Full-text search over indexed service logs. query uses Lucene syntax, "
    'for example: http_status:401 AND factory_site_id:ORK1, or "firmware_hash". '
    "Optional filters: service (gateway, validator, ledger-writer, archiver, monitor) and "
    "level (info, warning, error).",
    annotations=READ_ONLY,
)
async def search_logs(
    query: str,
    minutes: int = 15,
    service: str | None = None,
    level: str | None = None,
    limit: int = 50,
) -> dict:
    filters: list[dict] = [{"range": {"@timestamp": {"gte": f"now-{clamp(minutes, 1, 1440)}m"}}}]
    if service:
        filters.append({"term": {"service": service}})
    if level:
        filters.append({"term": {"level": level}})
    result = await backends.es_search(
        {
            "size": clamp(limit, 1, 200),
            "sort": [{"@timestamp": "desc"}],
            "_source": {"excludes": ["@timestamp"]},
            "track_total_hits": True,
            "query": {
                "bool": {
                    "must": [
                        {
                            "query_string": {
                                "query": query,
                                "default_operator": "AND",
                                "lenient": True,
                            }
                        }
                    ],
                    "filter": filters,
                }
            },
        }
    )
    return {"total": result["hits"]["total"]["value"], "logs": backends.log_hits(result)}


@mcp.tool(
    title="Error breakdown",
    description="Count warning and error logs over the last N minutes, grouped by one "
    "field (partner_id, factory_site_id, line_id, service, error_code, http_status), "
    "with the events involved and first/last occurrence. Use it to see who is failing "
    "and since when. Line ids repeat across sites, so pass factory_site_id when grouping "
    "by line_id.",
    annotations=READ_ONLY,
)
async def error_breakdown(
    minutes: int = 30,
    group_by: str = "partner_id",
    partner_id: str | None = None,
    factory_site_id: str | None = None,
) -> dict:
    allowed = {"partner_id", "factory_site_id", "line_id", "service", "error_code", "http_status"}
    if group_by not in allowed:
        raise ToolError(f"group_by must be one of {sorted(allowed)}")
    filters: list[dict] = [
        {"terms": {"level": ["warning", "error"]}},
        {"range": {"@timestamp": {"gte": f"now-{clamp(minutes, 1, 1440)}m"}}},
    ]
    if partner_id:
        filters.append({"term": {"partner_id": partner_id}})
    if factory_site_id:
        filters.append({"term": {"factory_site_id": factory_site_id}})
    result = await backends.es_search(
        {
            "size": 0,
            "query": {"bool": {"filter": filters}},
            "aggs": {
                "groups": {
                    "terms": {"field": group_by, "size": 20},
                    "aggs": {
                        "events": {"terms": {"field": "event", "size": 5}},
                        "error_codes": {"terms": {"field": "error_code", "size": 5}},
                        "first_seen": {"min": {"field": "@timestamp"}},
                        "last_seen": {"max": {"field": "@timestamp"}},
                    },
                }
            },
        }
    )
    buckets = result.get("aggregations", {}).get("groups", {}).get("buckets", [])
    return {
        "group_by": group_by,
        "minutes": minutes,
        "groups": [
            {
                group_by: b["key"],
                "count": b["doc_count"],
                "events": {e["key"]: e["doc_count"] for e in b["events"]["buckets"]},
                "error_codes": {e["key"]: e["doc_count"] for e in b["error_codes"]["buckets"]},
                "first_seen": b["first_seen"].get("value_as_string"),
                "last_seen": b["last_seen"].get("value_as_string"),
            }
            for b in buckets
        ],
    }


@mcp.tool(
    title="Trace event",
    description="Follow one webhook through every system by trace_id: gateway and "
    "pipeline logs, the receipt index, DLQ entry, ledger audit row, device record and "
    "any compliance alert.",
    annotations=READ_ONLY,
)
async def trace_event(trace_id: str) -> dict:
    logs = await backends.es_search(
        {
            "size": 100,
            "sort": [{"@timestamp": "asc"}],
            "_source": {"excludes": ["@timestamp"]},
            "query": {"term": {"trace_id": trace_id}},
        }
    )
    receipts = await backends.fetch_rows(
        "SELECT * FROM ingest.webhook_receipt WHERE trace_id = %s ORDER BY received_at",
        (trace_id,),
    )
    dead_letters = await backends.fetch_rows(
        "SELECT * FROM ingest.dlq_event WHERE trace_id = %s ORDER BY failed_at", (trace_id,)
    )
    audit = await backends.fetch_rows(
        "SELECT * FROM ledger.provisioning_audit WHERE trace_id = %s", (trace_id,)
    )
    serials = sorted({r["device_serial"] for r in receipts if r["device_serial"]})
    devices = await backends.fetch_rows(
        "SELECT * FROM ledger.device_provisioning WHERE device_serial = ANY(%s)", (serials,)
    )
    alerts = await backends.fetch_rows(
        "SELECT * FROM ops.compliance_alert WHERE trace_id = %s", (trace_id,)
    )
    return {
        "trace_id": trace_id,
        "logs": backends.log_hits(logs),
        "receipts": receipts,
        "dlq": dead_letters,
        "ledger_audit": audit,
        "devices": devices,
        "compliance_alerts": alerts,
    }


@mcp.tool(
    title="DLQ summary",
    description="Dead-lettered events over the last N minutes grouped by partner and "
    "error, with first/last occurrence and how many have been replayed.",
    annotations=READ_ONLY,
)
async def dlq_summary(minutes: int = 60) -> dict:
    return await backends.fetch(
        """
        SELECT partner_id,
               error_code,
               error_detail,
               count(*) AS events,
               count(DISTINCT device_serial) AS devices,
               count(*) FILTER (WHERE replayed_at IS NOT NULL) AS replayed,
               min(failed_at) AS first_seen,
               max(failed_at) AS last_seen
          FROM ingest.dlq_event
         WHERE failed_at > now() - make_interval(mins => %s)
         GROUP BY partner_id, error_code, error_detail
         ORDER BY events DESC
        """,
        (clamp(minutes, 1, 10080),),
        max_rows=50,
    )


@mcp.tool(
    title="DLQ sample",
    description="Read the newest messages on the dead-letter topic straight from Kafka, "
    "with error headers and the rejected payload. Does not commit offsets.",
    annotations=READ_ONLY,
)
async def dlq_sample(limit: int = 10, partner_id: str | None = None) -> dict:
    limit = clamp(limit, 1, 50)
    records = await backends.tail_topic(topics.DLQ, per_partition=limit * 4)
    if partner_id:
        records = [r for r in records if r["headers"].get("partner_id") == partner_id]
    records.sort(key=lambda r: r["headers"].get("failed_at", ""), reverse=True)
    return {"topic": topics.DLQ, "messages": records[:limit]}


@mcp.tool(
    title="Consumer lag",
    description="Committed offset, end offset and lag per partition for a consumer "
    "group (ledger-writer, validator, archiver, log-indexer). Partitions of the "
    "provisioning topics map one-to-one to factory sites.",
    annotations=READ_ONLY,
)
async def consumer_lag(group: str = "ledger-writer") -> dict:
    partitions = await backends.group_lag(group)
    for row in partitions:
        if row["topic"].startswith("device.provisioning"):
            row["factory_site_id"] = site_for_partition(row["partition"])
    return {
        "group": group,
        "total_lag": sum(p["lag"] for p in partitions),
        "partitions": partitions,
    }


@mcp.tool(
    title="Reconcile ledger",
    description="Cross-system reconciliation of gateway receipts against the ledger for "
    "the last N minutes. Returns counts per partner and status (IN_LEDGER, DLQ, "
    "DUPLICATE_*, IN_FLIGHT, MISSING, AUDIT_WITHOUT_LEDGER) and a sample of unexplained "
    "events with trace ids.",
    annotations=READ_ONLY,
)
async def reconcile_ledger(minutes: int = 30) -> dict:
    minutes = clamp(minutes, 1, 1440)
    counts = await backends.fetch_rows(
        """
        SELECT partner_id, recon_status, count(*) AS events
          FROM reporting.receipt_reconciliation
         WHERE received_at > now() - make_interval(mins => %s)
         GROUP BY partner_id, recon_status
         ORDER BY partner_id, recon_status
        """,
        (minutes,),
    )
    unexplained = await backends.fetch_rows(
        """
        SELECT recon_status, partner_id, factory_site_id, line_id, device_serial, event_type,
               event_id, trace_id, received_at, audit_outcome, archive_object
          FROM reporting.receipt_reconciliation
         WHERE received_at > now() - make_interval(mins => %s)
           AND recon_status IN ('MISSING', 'AUDIT_WITHOUT_LEDGER')
         ORDER BY received_at DESC
        """,
        (minutes,),
        max_rows=15,
    )
    return {"minutes": minutes, "counts": counts, "unexplained_sample": unexplained}


@mcp.tool(
    title="SLA status",
    description="Per-partner success rate, DLQ rate and p95 ledger latency over the last "
    "N minutes against the contracted SLA.",
    annotations=READ_ONLY,
)
async def sla_status(minutes: int = 60) -> dict:
    return await backends.fetch(
        "SELECT * FROM reporting.partner_sla(now() - make_interval(mins => %s), now())",
        (clamp(minutes, 1, 10080),),
    )


@mcp.resource(
    "runbook://index",
    title="Runbook index",
    description="List of SOP runbooks available under runbook://{slug}",
    mime_type="application/json",
)
def runbook_index() -> str:
    entries = []
    for path in sorted(settings.runbook_dir.glob("*.md")):
        heading = path.read_text().splitlines()[0].lstrip("# ").strip()
        entries.append({"slug": path.stem, "title": heading, "uri": f"runbook://{path.stem}"})
    return json.dumps(entries, indent=2)


@mcp.resource(
    "runbook://{slug}",
    title="Runbook",
    description="One SOP runbook in Markdown",
    mime_type="text/markdown",
)
def runbook(slug: str) -> str:
    available = {path.stem: path for path in settings.runbook_dir.glob("*.md")}
    if slug not in available:
        raise ValueError(f"no runbook {slug}; available: {sorted(available)}")
    return available[slug].read_text()


@mcp.resource(
    "schema://tables",
    title="Database schema",
    description="Tables, views and columns in the operational database",
    mime_type="text/plain",
)
async def database_schema() -> str:
    rows = await backends.fetch_rows(
        """
        SELECT table_schema, table_name, column_name, data_type
          FROM information_schema.columns
         WHERE table_schema IN ('ref', 'ingest', 'ledger', 'ops', 'reporting')
         ORDER BY table_schema, table_name, ordinal_position
        """,
        max_rows=500,
    )
    lines: list[str] = []
    current = None
    for row in rows:
        table = f"{row['table_schema']}.{row['table_name']}"
        if table != current:
            lines.append(f"\n{table}")
            current = table
        lines.append(f"  {row['column_name']}  {row['data_type']}")
    lines.append("\nreporting.partner_sla(p_from timestamptz, p_to timestamptz)  set-returning")
    return "\n".join(lines).strip()


@mcp.resource(
    "contract://provisioning-event/{version}",
    title="Webhook contract",
    description="JSON Schema for the provisioning webhook, version 1.0 or 2.0",
    mime_type="application/schema+json",
)
def contract(version: str) -> str:
    files = {"1.0": "provisioning_event.v1.schema.json", "2.0": "provisioning_event.v2.schema.json"}
    if version not in files:
        raise ValueError("version must be 1.0 or 2.0")
    return (settings.contracts_dir / files[version]).read_text()


@mcp.resource(
    "partners://registry",
    title="Partner registry",
    description="Partners, sites, lines, Kafka partition mapping and SLA terms",
    mime_type="application/json",
)
def partner_registry() -> str:
    partners = []
    for partner in registry().partners.values():
        partners.append(
            {
                "partner_id": partner.partner_id,
                "name": partner.name,
                "region": partner.region,
                "accepted_schema_versions": list(partner.accepted_schema_versions),
                "sla": vars(partner.sla),
                "sites": [
                    {
                        "factory_site_id": site.factory_site_id,
                        "city": site.city,
                        "timezone": site.timezone,
                        "kafka_partition": site.kafka_partition,
                        "gdpr_scope": site.gdpr_scope,
                        "lines": [line.line_id for line in site.lines],
                    }
                    for site in partner.sites
                ],
            }
        )
    return json.dumps(partners, indent=2)


@mcp.resource(
    "query://index",
    title="Saved investigation queries",
    description="Names of the saved SQL investigations available under query://{name}",
    mime_type="application/json",
)
def query_index() -> str:
    return json.dumps(sorted(path.stem for path in SQL_DIR.glob("*.sql")), indent=2)


@mcp.resource(
    "query://{name}",
    title="Saved investigation query",
    description="SQL text of one saved investigation, ready for run_sql",
    mime_type="application/sql",
)
def saved_query(name: str) -> str:
    available = {path.stem: path for path in SQL_DIR.glob("*.sql")}
    if name not in available:
        raise ValueError(f"no saved query {name}; available: {sorted(available)}")
    return available[name].read_text()


@mcp.prompt(
    title="Triage an incident",
    description="Structured first-pass investigation of one incident ticket",
)
def triage_incident(incident_id: str) -> str:
    return f"""Triage incident {incident_id} on the provisioning platform.

1. Call get_incident for {incident_id} and read the runbook it points to.
2. Establish scope: which partner, site and line, since when, how many events or devices.
   Use error_breakdown, dlq_summary or run_sql as the runbook suggests.
3. State one hypothesis for the cause, then test it against a second system. If logs
   suggest it, confirm in SQL or on the DLQ; if SQL suggests it, find the matching logs.
   Use trace_event on one or two representative trace ids.
4. Check for collateral impact: sla_status, consumer_lag and reconcile_ledger.
5. Report: impact, scope, evidence (with trace ids, counts and the queries used),
   most likely root cause, what would disprove it, and the next action from the runbook.

Say plainly when the evidence is incomplete. Do not propose a root cause that only one
source supports."""


@mcp.prompt(
    title="Draft an RCA",
    description="Postmortem draft for a resolved incident in the team's template",
)
def draft_rca(incident_id: str) -> str:
    return f"""Write a postmortem for incident {incident_id}.

Gather the facts with get_incident, reconcile_ledger, dlq_summary, sla_status and
run_sql before writing. Use these sections: Summary, Impact (devices, partners, SLA),
Timeline (UTC), Detection, Root cause, Contributing factors, Resolution, Data repair,
What went well, What did not, Action items (owner and due date left blank).

Every number must come from a tool result in this conversation. Keep it blameless and
under one page."""


@mcp.prompt(
    title="Stakeholder update",
    description="Incident update written for a specific audience",
)
def stakeholder_update(incident_id: str, audience: str = "partner engineering") -> str:
    return f"""Write an incident update about {incident_id} for this audience: {audience}.

Use get_incident and sla_status for the facts. For partner engineering, be specific
about what their systems sent, what we rejected and what they need to change, with one
example trace id. For operations leadership, lead with impact on production and SLA,
current status and next update time, and leave out internal mechanics.

Five sentences at most. No speculation about cause beyond what the evidence shows."""
