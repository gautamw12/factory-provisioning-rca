from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Line:
    line_id: str
    devices_per_sec: float
    model_code: str


@dataclass(frozen=True)
class Site:
    factory_site_id: str
    city: str
    country: str
    timezone: str
    kafka_partition: int
    gdpr_scope: bool
    lines: tuple[Line, ...]


@dataclass(frozen=True)
class Sla:
    ledger_latency_p95_ms: int
    min_success_rate_pct: float
    max_dlq_rate_pct: float
    support_tier: str


@dataclass(frozen=True)
class Partner:
    partner_id: str
    name: str
    region: str
    country: str
    secret: str
    accepted_schema_versions: tuple[str, ...]
    sla: Sla
    sites: tuple[Site, ...]


class Registry:
    def __init__(self, partners: list[Partner]):
        self.partners = {p.partner_id: p for p in partners}
        self._sites = {s.factory_site_id: (p, s) for p in partners for s in p.sites}

    @classmethod
    def load(cls, path: Path) -> "Registry":
        raw = yaml.safe_load(path.read_text())
        partners = []
        for item in raw["partners"]:
            sites = tuple(
                Site(
                    factory_site_id=s["factory_site_id"],
                    city=s["city"],
                    country=s["country"],
                    timezone=s["timezone"],
                    kafka_partition=s["kafka_partition"],
                    gdpr_scope=s.get("gdpr_scope", False),
                    lines=tuple(Line(**line) for line in s["lines"]),
                )
                for s in item["sites"]
            )
            partners.append(
                Partner(
                    partner_id=item["partner_id"],
                    name=item["name"],
                    region=item["region"],
                    country=item["country"],
                    secret=item["secret"],
                    accepted_schema_versions=tuple(item["accepted_schema_versions"]),
                    sla=Sla(**item["sla"]),
                    sites=sites,
                )
            )
        return cls(partners)

    def partner(self, partner_id: str) -> Partner | None:
        return self.partners.get(partner_id)

    def site(self, factory_site_id: str) -> tuple[Partner, Site] | None:
        return self._sites.get(factory_site_id)

    def site_for_partition(self, partition: int) -> Site | None:
        for _, site in self._sites.values():
            if site.kafka_partition == partition:
                return site
        return None

    def all_sites(self) -> list[tuple[Partner, Site]]:
        return list(self._sites.values())
