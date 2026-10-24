"""Fast unit tests (no Spark): configuration, mappings, quality rules, SQL helpers."""
from __future__ import annotations

from datetime import datetime

import pytest

from commerce_platform.config import VALID_ENVS, load_config
from commerce_platform.io.jdbc import incremental_query, upper_bound
from commerce_platform.mapping import ColumnMap, load_mappings, parse_mapping, render_markdown
from commerce_platform.quality.engine import Check, load_checks, volume_anomaly_ratio
from commerce_platform.run import JOBS
from commerce_platform.sources import ORACLE_TABLES


@pytest.mark.parametrize("env", VALID_ENVS)
def test_every_env_config_loads(env):
    cfg = load_config(env, environ={})
    assert cfg.env == env
    assert cfg.lake.silver.endswith("/silver")
    assert cfg.slo.streaming_freshness_minutes > 0


def test_env_overrides_and_secrets_come_from_environment():
    cfg = load_config("dev", environ={"KAFKA_BOOTSTRAP": "kafka:9092", "LAKE_ROOT": "/tmp/lake",
                                      "METRICS_ENABLED": "false", "ORACLE_PASSWORD": "x"})
    assert cfg.kafka.bootstrap == "kafka:9092"
    assert cfg.lake.table("gold.fact_order_lines") == "/tmp/lake/gold/fact_order_lines"
    assert cfg.metrics.enabled is False
    assert "password" not in cfg.raw["oracle"]  # YAML only names the env var holding the secret
    assert cfg.oracle.password_env == "ORACLE_PASSWORD"


def test_azure_envs_read_from_adls_and_landing():
    for env in ("staging", "prod"):
        cfg = load_config(env, environ={})
        assert cfg.lake.root.startswith("abfss://")
        assert cfg.oracle.ingest_mode == "landing"


def test_unknown_env_rejected():
    with pytest.raises(ValueError):
        load_config("qa", environ={})


def test_all_mappings_are_valid_and_cover_every_oracle_table():
    mappings = load_mappings()
    sources = {m.source for m in mappings.values()}
    for t in ORACLE_TABLES:
        assert f"bronze.oracle_{t.name}" in sources
    assert "bronze.crm_customers" in sources
    for m in mappings.values():
        assert m.keys and m.sequence_by


def test_mapping_rejects_column_with_both_source_and_expr():
    with pytest.raises(ValueError):
        ColumnMap(target="x", type="int", source="X", expr="X + 1")


def test_mapping_rejects_unmapped_key():
    doc = {"name": "t", "source": "bronze.t", "target": "silver.t", "keys": ["missing"],
           "columns": [{"target": "id", "source": "ID", "type": "bigint"}]}
    with pytest.raises(ValueError, match="missing"):
        parse_mapping(doc)


def test_mapping_docs_render_a_table_per_mapping():
    md = render_markdown(load_mappings())
    assert md.count("| Target column |") == len(load_mappings())
    assert "silver.orders" in md


@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_quality_rule_files_parse(layer):
    checks = load_checks(layer)
    assert len(checks) >= 10
    assert len({(c.table, c.id) for c in checks}) == len(checks), "check ids must be unique per table"


def test_check_validation():
    with pytest.raises(ValueError):
        Check(table="t", type="bogus")
    with pytest.raises(ValueError):
        Check(table="t", type="not_null", column="a", threshold=1.5)


@pytest.mark.parametrize(
    ("today", "history", "expected"),
    [(100, [], 1.0), (100, [90, 110, 100], 1.0), (20, [90, 110, 100], 0.0), (300, [100, 100], 0.0),
     (0, [0, 0], 1.0)],
)
def test_volume_anomaly(today, history, expected):
    ratio, _ = volume_anomaly_ratio(today, history, max_deviation_pct=50)
    assert ratio == expected


def test_incremental_query_window():
    until = datetime(2026, 10, 12, 10, 0, 0)
    first = incremental_query("COMMERCE", "orders", "UPDATED_AT", None, until)
    assert first == "SELECT * FROM COMMERCE.orders WHERE UPDATED_AT <= TIMESTAMP '2026-10-12 10:00:00.000000'"
    nxt = incremental_query("COMMERCE", "orders", "UPDATED_AT", datetime(2026, 10, 12, 9), until)
    assert "UPDATED_AT > TIMESTAMP '2026-10-12 09:00:00.000000' AND" in nxt


def test_upper_bound_applies_safety_lag():
    assert upper_bound(datetime(2026, 10, 12, 10, 0, 30), 120) == datetime(2026, 10, 12, 9, 58, 30)


def test_every_registered_job_module_imports():
    import importlib

    for name, module in JOBS.items():
        assert hasattr(importlib.import_module(module), "main"), name
