import argparse
import io
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
from openpyxl import Workbook
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from provisioning.settings import settings

HEADER_FILL = PatternFill("solid", start_color="1F3864")
HEADER_FONT = Font(bold=True, color="FFFFFF")
BREACH_FILL = PatternFill("solid", start_color="F8CBAD")
OK_FILL = PatternFill("solid", start_color="C6E0B4")

QUERIES = {
    "SLA by partner": """
        SELECT partner_id, region, support_tier, received, in_ledger, dead_lettered, duplicates,
               unexplained, in_flight, success_rate_pct, sla_min_success_rate_pct, dlq_rate_pct,
               sla_max_dlq_rate_pct, ledger_latency_p95_ms, sla_latency_p95_ms,
               CASE WHEN sla_breached THEN 'BREACH' ELSE 'OK' END AS sla_status
          FROM reporting.partner_sla(%(start)s, %(end)s)
    """,
    "Incidents": """
        SELECT incident_id, severity, category, status, title, partner_id, factory_site_id,
               opened_at, resolved_at, duration_minutes, peak_value, threshold, runbook, root_cause
          FROM reporting.incident_summary
         WHERE opened_at >= %(start)s AND opened_at < %(end)s
         ORDER BY opened_at
    """,
    "Reconciliation": """
        SELECT partner_id, event_type, recon_status, count(*) AS events
          FROM reporting.receipt_reconciliation
         WHERE received_at >= %(start)s AND received_at < %(end)s
         GROUP BY partner_id, event_type, recon_status
         ORDER BY partner_id, event_type, recon_status
    """,
    "Dead letters": """
        SELECT partner_id, error_code, split_part(error_detail, ';', 1) AS first_violation,
               count(*) AS events, count(DISTINCT device_serial) AS devices,
               count(*) FILTER (WHERE replayed_at IS NULL) AS awaiting_replay,
               min(failed_at) AS first_seen, max(failed_at) AS last_seen
          FROM ingest.dlq_event
         WHERE failed_at >= %(start)s AND failed_at < %(end)s
         GROUP BY 1, 2, 3
         ORDER BY events DESC
    """,
    "Yield by line": """
        SELECT partner_id, factory_site_id, line_id, sum(devices_started) AS devices_started,
               sum(firmware_failed) AS firmware_failed, sum(activated) AS activated,
               round(100.0 * sum(activated) / NULLIF(sum(devices_started), 0), 2)
                   AS first_pass_yield_pct
          FROM reporting.line_yield_hourly
         WHERE hour >= date_trunc('hour', %(start)s::timestamptz) AND hour < %(end)s
         GROUP BY 1, 2, 3
         ORDER BY first_pass_yield_pct
    """,
    "Compliance alerts": """
        SELECT partner_id, factory_site_id, gdpr_scope, field_path, pii_type,
               count(DISTINCT trace_id) AS events, sum(occurrences) AS values_masked,
               min(detected_at) AS first_detected, max(detected_at) AS last_detected
          FROM ops.compliance_alert
         WHERE detected_at >= %(start)s AND detected_at < %(end)s
         GROUP BY 1, 2, 3, 4, 5
         ORDER BY events DESC
    """,
}

SUMMARY_SQL = """
SELECT (SELECT count(*) FROM ledger.device_provisioning
         WHERE status = 'ACTIVATED' AND activated_at >= %(start)s AND activated_at < %(end)s),
       (SELECT count(*) FROM ops.incident_ticket
         WHERE opened_at >= %(start)s AND opened_at < %(end)s),
       (SELECT count(*) FROM ops.incident_ticket
         WHERE opened_at >= %(start)s AND opened_at < %(end)s AND severity = 'SEV1'),
       (SELECT round(avg(extract(epoch FROM resolved_at - opened_at))::numeric / 60, 1)
          FROM ops.incident_ticket
         WHERE status = 'RESOLVED' AND opened_at >= %(start)s AND opened_at < %(end)s)
"""


def cell_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def write_table(sheet, columns: list[str], rows: list[tuple]) -> None:
    sheet.append([c.replace("_", " ") for c in columns])
    for cell in sheet[1]:
        cell.font = HEADER_FONT
        cell.fill = HEADER_FILL
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    for row in rows:
        sheet.append([cell_value(v) for v in row])
    sheet.freeze_panes = "A2"
    if rows:
        sheet.auto_filter.ref = sheet.dimensions
    for index, column in enumerate(columns, start=1):
        longest = max([len(column)] + [len(str(cell_value(r[index - 1]) or "")) for r in rows])
        sheet.column_dimensions[get_column_letter(index)].width = min(max(longest + 2, 10), 60)


def build(conn: psycopg.Connection, start: datetime, end: datetime) -> Workbook:
    params = {"start": start, "end": end}
    workbook = Workbook()
    summary = workbook.active
    summary.title = "Summary"

    results = {}
    for name, sql in QUERIES.items():
        cursor = conn.execute(sql, params)
        columns = [d.name for d in cursor.description]
        results[name] = (columns, cursor.fetchall())
        write_table(workbook.create_sheet(name), columns, results[name][1])

    columns, sla_rows = results["SLA by partner"]
    sla_sheet = workbook["SLA by partner"]
    status_col = columns.index("sla_status") + 1
    for row_index in range(2, len(sla_rows) + 2):
        cell = sla_sheet.cell(row=row_index, column=status_col)
        cell.fill = BREACH_FILL if cell.value == "BREACH" else OK_FILL

    activated, incidents, sev1, mttr = conn.execute(SUMMARY_SQL, params).fetchone()
    sla = [dict(zip(columns, row, strict=True)) for row in sla_rows]
    received = sum(r["received"] for r in sla)
    settled = received - sum(r["in_flight"] for r in sla)
    in_ledger = sum(r["in_ledger"] for r in sla)

    summary["A1"] = "Provisioning platform SLA report"
    summary["A1"].font = Font(bold=True, size=14)
    facts = [
        ("Period start (UTC)", start.strftime("%Y-%m-%d %H:%M")),
        ("Period end (UTC)", end.strftime("%Y-%m-%d %H:%M")),
        ("Devices activated", activated),
        ("Webhooks accepted", received),
        ("In ledger", in_ledger),
        ("Ledger success rate %", round(100 * in_ledger / settled, 3) if settled else None),
        ("Unexplained ledger gaps", sum(r["unexplained"] for r in sla)),
        ("Partners outside SLA", sum(r["sla_status"] == "BREACH" for r in sla)),
        ("Incidents opened", incidents),
        ("SEV1 incidents", sev1),
        ("MTTR minutes", cell_value(mttr)),
    ]
    for offset, (label, value) in enumerate(facts, start=3):
        summary.cell(row=offset, column=1, value=label).font = Font(bold=True)
        summary.cell(row=offset, column=2, value=value)
    summary.column_dimensions["A"].width = 28
    summary.column_dimensions["B"].width = 20

    if sla_rows:
        chart = BarChart()
        chart.type = "col"
        chart.title = "Success rate against SLA by partner"
        chart.y_axis.title = "%"
        chart.y_axis.scaling.min = 80
        chart.y_axis.scaling.max = 100
        last = len(sla_rows) + 1
        for name in ("success_rate_pct", "sla_min_success_rate_pct"):
            col = columns.index(name) + 1
            chart.add_data(
                Reference(sla_sheet, min_col=col, min_row=1, max_row=last), titles_from_data=True
            )
        chart.set_categories(Reference(sla_sheet, min_col=1, min_row=2, max_row=last))
        chart.height = 9
        chart.width = 18
        summary.add_chart(chart, "D3")
    return workbook


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m provisioning.sla_report",
        description="Write the SLA, incident and reconciliation workbook for a period",
    )
    parser.add_argument("--hours", type=float, default=24, help="length of the period ending now")
    parser.add_argument("--out", default="sla-report.xlsx", help="output path, or - for stdout")
    args = parser.parse_args()

    end = datetime.now(UTC).replace(second=0, microsecond=0)
    start = end - timedelta(hours=args.hours)
    with psycopg.connect(settings.postgres_ro_dsn) as conn:
        conn.execute("SET statement_timeout = '120s'")
        workbook = build(conn, start, end)

    if args.out == "-":
        buffer = io.BytesIO()
        workbook.save(buffer)
        sys.stdout.buffer.write(buffer.getvalue())
    else:
        workbook.save(args.out)
        print(f"wrote {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
