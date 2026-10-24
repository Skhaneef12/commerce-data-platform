"""Metadata-driven source-to-target mapping (bronze -> silver).

Each silver table is described by a YAML file in resources/mappings/. The same
file drives three things:
  1. the transformation (rename, cast, cleanse expressions)
  2. not-null enforcement (bad rows -> quarantine)
  3. the generated documentation: docs/source-to-target-mapping.md

Adding a column to silver is a one-line YAML change, reviewed like code.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from importlib import resources

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

LINEAGE_COLS = ("_ingested_at", "_batch_id")


@dataclass(frozen=True)
class ColumnMap:
    target: str
    type: str
    source: str | None = None
    expr: str | None = None
    nullable: bool = True
    description: str = ""

    def __post_init__(self) -> None:
        if bool(self.source) == bool(self.expr):
            raise ValueError(f"column {self.target!r}: set exactly one of 'source' or 'expr'")

    def to_column(self) -> Column:
        base = F.expr(self.expr) if self.expr else F.col(self.source)
        return base.cast(self.type).alias(self.target)

    @property
    def rule(self) -> str:
        return self.expr if self.expr else f"direct ({self.source})"


@dataclass(frozen=True)
class TableMapping:
    name: str
    source: str
    target: str
    keys: list[str]
    columns: list[ColumnMap]
    sequence_by: str | None = None
    partition_by: list[str] = field(default_factory=list)
    description: str = ""

    def __post_init__(self) -> None:
        targets = [c.target for c in self.columns]
        if len(set(targets)) != len(targets):
            raise ValueError(f"{self.name}: duplicate target columns")
        for k in [*self.keys, *self.partition_by, *([self.sequence_by] if self.sequence_by else [])]:
            if k not in targets:
                raise ValueError(f"{self.name}: {k!r} is not a mapped target column")

    @property
    def required(self) -> list[str]:
        return [c.target for c in self.columns if not c.nullable]


def parse_mapping(doc: dict) -> TableMapping:
    cols = [ColumnMap(**c) for c in doc.pop("columns")]
    return TableMapping(columns=cols, **doc)


def load_mappings() -> dict[str, TableMapping]:
    folder = resources.files("commerce_platform").joinpath("resources/mappings")
    out = {}
    for f in sorted(folder.iterdir(), key=lambda p: p.name):
        if f.name.endswith(".yaml"):
            m = parse_mapping(yaml.safe_load(f.read_text()))
            out[m.name] = m
    return out


def apply_mapping(df: DataFrame, m: TableMapping) -> DataFrame:
    lineage = [F.col(c) for c in LINEAGE_COLS if c in df.columns]
    return df.select(*[c.to_column() for c in m.columns], *lineage)


def split_required(df: DataFrame, m: TableMapping) -> tuple[DataFrame, DataFrame]:
    """(rows with all required columns, rows missing some -> quarantine with reason)."""
    if not m.required:
        return df, df.limit(0).withColumn("_reject_reason", F.lit(None).cast("string"))
    reason = F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(f"null_{c}")) for c in m.required])
    tagged = df.withColumn("_reject_reason", reason)
    return (tagged.where("_reject_reason = ''").drop("_reject_reason"),
            tagged.where("_reject_reason != ''"))


def render_markdown(mappings: dict[str, TableMapping]) -> str:
    lines = ["# Source-to-Target Mapping (bronze -> silver)", "",
             "_Generated from `src/commerce_platform/resources/mappings/*.yaml` by "
             "`python tools/render_mapping_docs.py`. Do not edit by hand._", ""]
    for m in mappings.values():
        lines += [f"## {m.target}", "", m.description, "",
                  f"- **Source:** `{m.source}`",
                  f"- **Business key:** `{', '.join(m.keys)}`",
                  f"- **Latest version wins by:** `{m.sequence_by or '-'}`",
                  f"- **Partitioned by:** `{', '.join(m.partition_by) or '-'}`", "",
                  "| Target column | Type | Required | Transformation rule | Description |",
                  "|---|---|---|---|---|"]
        for c in m.columns:
            rule = c.rule.replace("|", "\\|")
            lines.append(f"| `{c.target}` | {c.type} | {'yes' if not c.nullable else ''} | `{rule}` | "
                         f"{c.description} |")
        lines.append("")
    return "\n".join(lines)
