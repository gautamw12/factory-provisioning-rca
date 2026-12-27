import json
import os

import pytest
from mcp import Client

pytestmark = pytest.mark.e2e

MCP_URL = os.environ.get("MCP_URL", "http://localhost:8765/mcp")

EXPECTED_TOOLS = {
    "list_incidents",
    "get_incident",
    "run_sql",
    "search_logs",
    "error_breakdown",
    "trace_event",
    "dlq_summary",
    "dlq_sample",
    "consumer_lag",
    "reconcile_ledger",
    "sla_status",
}


def payload(result) -> dict:
    return json.loads(result.content[0].text)


async def test_server_exposes_read_only_tools_resources_and_prompts():
    async with Client(MCP_URL) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == EXPECTED_TOOLS
        assert all(t.annotations.read_only_hint for t in tools)

        templates = (await client.list_resource_templates()).resource_templates
        assert {t.uri_template for t in templates} >= {"runbook://{slug}", "query://{name}"}

        prompts = (await client.list_prompts()).prompts
        assert {p.name for p in prompts} == {"triage_incident", "draft_rca", "stakeholder_update"}


async def test_sla_status_covers_every_partner():
    async with Client(MCP_URL) as client:
        result = payload(await client.call_tool("sla_status", {"minutes": 10}))
        assert {row["partner_id"] for row in result["rows"]} == {
            "apac-coromandel",
            "apac-pearldelta",
            "emea-halden",
            "emea-moravia",
            "us-lonestar",
        }


async def test_run_sql_reads_but_cannot_write():
    async with Client(MCP_URL) as client:
        count_partners = {"query": "SELECT count(*) AS n FROM ref.partner"}
        read = await client.call_tool("run_sql", count_partners)
        assert payload(read)["rows"] == [{"n": 5}]

        for statement in (
            "DELETE FROM ledger.device_provisioning",
            "WITH gone AS (DELETE FROM ops.incident_ticket RETURNING 1) SELECT count(*) FROM gone",
            "SELECT 1; DROP TABLE ref.partner",
        ):
            result = await client.call_tool("run_sql", {"query": statement})
            assert result.is_error, statement

        after = await client.call_tool("run_sql", count_partners)
        assert payload(after)["rows"] == [{"n": 5}]


async def test_lag_tool_maps_partitions_to_sites():
    async with Client(MCP_URL) as client:
        result = payload(await client.call_tool("consumer_lag", {"group": "ledger-writer"}))
        sites = {p["factory_site_id"] for p in result["partitions"]}
        assert {"ORK1", "BRQ1", "SZX2", "MAA1", "AUS1"} <= sites


async def test_runbooks_and_saved_queries_are_readable():
    async with Client(MCP_URL) as client:
        index = await client.read_resource("runbook://index")
        slugs = {entry["slug"] for entry in json.loads(index.contents[0].text)}
        assert {"schema-drift-dlq", "ledger-reconciliation-gap", "pii-leak"} <= slugs

        runbook = await client.read_resource("runbook://schema-drift-dlq")
        assert runbook.contents[0].text.startswith("# ")

        queries = await client.read_resource("query://index")
        assert "01_receipt_ledger_reconciliation" in json.loads(queries.contents[0].text)
