"""Environment configuration.

One YAML file per environment (resources/config/{dev,docker,staging,prod}.yaml),
plus environment-variable overrides for anything that differs per machine or is
secret. Secrets are never stored in YAML: the YAML names the env var to read.

    cfg = load_config("dev")
    cfg.lake.silver            # ./lake/silver locally, abfss://... in Azure
    cfg.oracle.password        # read from $ORACLE_PASSWORD
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

VALID_ENVS = ("dev", "docker", "staging", "prod")

# Env var -> dotted config key. Lets Docker/CI/Databricks override without new YAML files.
ENV_OVERRIDES = {
    "LAKE_ROOT": "lake_root",
    "KAFKA_BOOTSTRAP": "kafka.bootstrap",
    "ORACLE_HOST": "oracle.host",
    "ORACLE_PORT": "oracle.port",
    "ORACLE_SERVICE": "oracle.service",
    "ORACLE_USER": "oracle.user",
    "INGEST_MODE": "oracle.ingest_mode",
    "MONGO_ENABLED": "mongo.enabled",
    "PUSHGATEWAY": "metrics.pushgateway",
    "METRICS_ENABLED": "metrics.enabled",
    "SPARK_MASTER": "spark.master",
    "SHUFFLE_PARTITIONS": "spark.shuffle_partitions",
}


@dataclass(frozen=True)
class LakePaths:
    root: str

    @property
    def landing(self) -> str:
        return f"{self.root}/landing"

    @property
    def bronze(self) -> str:
        return f"{self.root}/bronze"

    @property
    def silver(self) -> str:
        return f"{self.root}/silver"

    @property
    def gold(self) -> str:
        return f"{self.root}/gold"

    @property
    def quality(self) -> str:
        return f"{self.root}/quality"

    @property
    def quarantine(self) -> str:
        return f"{self.root}/quarantine"

    @property
    def checkpoints(self) -> str:
        return f"{self.root}/_checkpoints"

    @property
    def state(self) -> str:
        return f"{self.root}/_state"

    def table(self, layer_and_name: str) -> str:
        """'silver.orders' -> '<root>/silver/orders'."""
        layer, name = layer_and_name.split(".", 1)
        return f"{getattr(self, layer)}/{name}"


@dataclass(frozen=True)
class OracleConfig:
    host: str
    port: int
    service: str
    user: str
    password_env: str
    schema: str
    ingest_mode: str  # "jdbc" (read Oracle directly) or "landing" (read Parquet landed by ADF)
    fetch_size: int = 10_000

    @property
    def password(self) -> str:
        return os.environ.get(self.password_env, "")

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:oracle:thin:@//{self.host}:{self.port}/{self.service}"

    @property
    def dsn(self) -> str:
        return f"{self.host}:{self.port}/{self.service}"


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap: str
    clicks_topic: str
    order_events_topic: str
    max_offsets_per_trigger: int = 50_000


@dataclass(frozen=True)
class MongoConfig:
    enabled: bool
    uri_env: str
    database: str

    @property
    def uri(self) -> str:
        return os.environ.get(self.uri_env, "mongodb://localhost:27017")


@dataclass(frozen=True)
class MetricsConfig:
    enabled: bool
    pushgateway: str


@dataclass(frozen=True)
class SparkConfig:
    master: str | None
    shuffle_partitions: int


@dataclass(frozen=True)
class SloConfig:
    streaming_freshness_minutes: int
    gold_freshness_hours: int
    min_daily_orders: int


@dataclass(frozen=True)
class StreamingConfig:
    session_gap: str
    watermark: str
    trigger_interval: str


@dataclass(frozen=True)
class Config:
    env: str
    lake: LakePaths
    oracle: OracleConfig
    kafka: KafkaConfig
    mongo: MongoConfig
    metrics: MetricsConfig
    spark: SparkConfig
    slo: SloConfig
    streaming: StreamingConfig
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


def _set_dotted(d: dict[str, Any], dotted: str, value: str) -> None:
    keys = dotted.split(".")
    for k in keys[:-1]:
        d = d.setdefault(k, {})
    d[keys[-1]] = value


def _as_bool(v: Any) -> bool:
    return v if isinstance(v, bool) else str(v).strip().lower() in {"1", "true", "yes", "on"}


def apply_env_overrides(raw: dict[str, Any], environ: dict[str, str] | None = None) -> dict[str, Any]:
    environ = os.environ if environ is None else environ
    for var, key in ENV_OVERRIDES.items():
        if environ.get(var) not in (None, ""):
            _set_dotted(raw, key, environ[var])
    return raw


def read_raw(env: str) -> dict[str, Any]:
    if env not in VALID_ENVS:
        raise ValueError(f"unknown env {env!r}; expected one of {VALID_ENVS}")
    text = resources.files("commerce_platform").joinpath(f"resources/config/{env}.yaml").read_text()
    return yaml.safe_load(text)


def build_config(raw: dict[str, Any]) -> Config:
    o, k, m, mt, s, slo, st = (raw[x] for x in ("oracle", "kafka", "mongo", "metrics", "spark", "slo",
                                                  "streaming"))
    lake_root = str(raw["lake_root"])
    if not lake_root.startswith(("abfss://", "s3://", "dbfs:/", "/")):
        lake_root = str(Path(lake_root).resolve())  # Spark needs absolute local paths
    return Config(
        env=raw["env"],
        lake=LakePaths(lake_root.rstrip("/")),
        oracle=OracleConfig(
            host=o["host"], port=int(o["port"]), service=o["service"], user=o["user"],
            password_env=o["password_env"], schema=o["schema"], ingest_mode=o["ingest_mode"],
            fetch_size=int(o.get("fetch_size", 10_000)),
        ),
        kafka=KafkaConfig(
            bootstrap=k["bootstrap"], clicks_topic=k["clicks_topic"],
            order_events_topic=k["order_events_topic"],
            max_offsets_per_trigger=int(k.get("max_offsets_per_trigger", 50_000)),
        ),
        mongo=MongoConfig(enabled=_as_bool(m["enabled"]), uri_env=m["uri_env"], database=m["database"]),
        metrics=MetricsConfig(enabled=_as_bool(mt["enabled"]), pushgateway=mt["pushgateway"]),
        spark=SparkConfig(master=s.get("master") or None, shuffle_partitions=int(s["shuffle_partitions"])),
        slo=SloConfig(
            streaming_freshness_minutes=int(slo["streaming_freshness_minutes"]),
            gold_freshness_hours=int(slo["gold_freshness_hours"]),
            min_daily_orders=int(slo["min_daily_orders"]),
        ),
        streaming=StreamingConfig(
            session_gap=st["session_gap"], watermark=st["watermark"], trigger_interval=st["trigger_interval"]
        ),
        raw=raw,
    )


def load_config(env: str | None = None, environ: dict[str, str] | None = None) -> Config:
    environ = os.environ if environ is None else environ
    env = env or environ.get("COMMERCE_ENV", "dev")
    return build_config(apply_env_overrides(read_raw(env), environ))
