import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    postgres_dsn: str
    postgres_ro_dsn: str
    elasticsearch_url: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    fault_controller_url: str
    pii_hash_salt: str
    contract_v2_partners: frozenset[str]
    config_dir: Path
    contracts_dir: Path
    runbook_dir: Path
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        v2_partners = env("CONTRACT_V2_PARTNERS", "")
        return cls(
            kafka_bootstrap=env("KAFKA_BOOTSTRAP", "localhost:19092"),
            postgres_dsn=env(
                "POSTGRES_DSN",
                "postgresql://provisioning:provisioning@localhost:5432/provisioning",
            ),
            postgres_ro_dsn=env(
                "POSTGRES_RO_DSN",
                "postgresql://triage_ro:triage_ro@localhost:5432/provisioning",
            ),
            elasticsearch_url=env("ELASTICSEARCH_URL", "http://localhost:9200").rstrip("/"),
            s3_endpoint=env("S3_ENDPOINT", "http://localhost:8333"),
            s3_access_key=env("S3_ACCESS_KEY", "provisioning"),
            s3_secret_key=env("S3_SECRET_KEY", "provisioning-secret"),
            s3_bucket=env("S3_BUCKET", "provisioning-archive"),
            fault_controller_url=env("FAULT_CONTROLLER_URL", "http://localhost:8090").rstrip("/"),
            pii_hash_salt=env("PII_HASH_SALT", "dev-only-salt"),
            contract_v2_partners=frozenset(p.strip() for p in v2_partners.split(",") if p.strip()),
            config_dir=Path(env("CONFIG_DIR", "config")),
            contracts_dir=Path(env("CONTRACTS_DIR", "contracts")),
            runbook_dir=Path(env("RUNBOOK_DIR", "docs/sop")),
            log_level=env("LOG_LEVEL", "info").lower(),
        )


settings = Settings.from_env()
