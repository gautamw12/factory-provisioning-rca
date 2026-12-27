import psycopg

from provisioning.registry import Registry
from provisioning.settings import settings


def seed(conn: psycopg.Connection, registry: Registry) -> None:
    for partner in registry.partners.values():
        conn.execute(
            """
            INSERT INTO ref.partner (partner_id, name, region, country, accepted_schema_versions)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (partner_id) DO UPDATE
               SET name = EXCLUDED.name,
                   region = EXCLUDED.region,
                   country = EXCLUDED.country,
                   accepted_schema_versions = EXCLUDED.accepted_schema_versions
            """,
            (
                partner.partner_id,
                partner.name,
                partner.region,
                partner.country,
                list(partner.accepted_schema_versions),
            ),
        )
        conn.execute(
            """
            INSERT INTO ref.sla_contract
                (partner_id, ledger_latency_p95_ms, min_success_rate_pct, max_dlq_rate_pct,
                 support_tier)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (partner_id) DO UPDATE
               SET ledger_latency_p95_ms = EXCLUDED.ledger_latency_p95_ms,
                   min_success_rate_pct = EXCLUDED.min_success_rate_pct,
                   max_dlq_rate_pct = EXCLUDED.max_dlq_rate_pct,
                   support_tier = EXCLUDED.support_tier
            """,
            (
                partner.partner_id,
                partner.sla.ledger_latency_p95_ms,
                partner.sla.min_success_rate_pct,
                partner.sla.max_dlq_rate_pct,
                partner.sla.support_tier,
            ),
        )
        for site in partner.sites:
            conn.execute(
                """
                INSERT INTO ref.factory_site
                    (factory_site_id, partner_id, city, country, timezone, kafka_partition,
                     gdpr_scope)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (factory_site_id) DO UPDATE
                   SET city = EXCLUDED.city,
                       country = EXCLUDED.country,
                       timezone = EXCLUDED.timezone,
                       kafka_partition = EXCLUDED.kafka_partition,
                       gdpr_scope = EXCLUDED.gdpr_scope
                """,
                (
                    site.factory_site_id,
                    partner.partner_id,
                    site.city,
                    site.country,
                    site.timezone,
                    site.kafka_partition,
                    site.gdpr_scope,
                ),
            )
            for line in site.lines:
                conn.execute(
                    """
                    INSERT INTO ref.production_line (factory_site_id, line_id, model_code)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (factory_site_id, line_id) DO UPDATE
                       SET model_code = EXCLUDED.model_code
                    """,
                    (site.factory_site_id, line.line_id, line.model_code),
                )


def main() -> None:
    registry = Registry.load(settings.config_dir / "partners.yaml")
    with psycopg.connect(settings.postgres_dsn) as conn:
        seed(conn, registry)
    sites = sum(len(p.sites) for p in registry.partners.values())
    print(f"seeded {len(registry.partners)} partners, {sites} sites")


if __name__ == "__main__":
    main()
