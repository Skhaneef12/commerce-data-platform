"""Delta Lake write patterns used across the platform.

  merge_upsert        idempotent upsert by business key; the newest record wins (sequence column)
  scd2_merge          Slowly Changing Dimension Type 2: keep history, one current row per key
  overwrite_partitions  replace just the partitions being rebuilt (replaceWhere); safe re-runs
"""
from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def table_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def latest_per_key(df: DataFrame, keys: Sequence[str], sequence_col: str) -> DataFrame:
    """Keep one row per key: the one with the highest sequence value.

    Needed before MERGE, because MERGE fails if two source rows match one target row.
    """
    w = Window.partitionBy(*keys).orderBy(F.col(sequence_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def merge_upsert(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    keys: Sequence[str],
    sequence_col: str | None = None,
    partition_by: Sequence[str] | None = None,
) -> None:
    """Insert new keys, update existing keys only if the incoming row is newer.

    The `sequence_col` guard makes the write idempotent and order-independent:
    replaying old data (a backfill, a retried batch, late events) never overwrites
    a newer version of the row.
    """
    from delta.tables import DeltaTable

    if sequence_col:
        df = latest_per_key(df, keys, sequence_col)

    if not table_exists(spark, path):
        writer = df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)
        return

    cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    update_cond = f"s.`{sequence_col}` > t.`{sequence_col}`" if sequence_col else None
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll(condition=update_cond)
        .whenNotMatchedInsertAll()
        .execute()
    )


def overwrite_partitions(df: DataFrame, path: str, partition_col: str, values: Sequence[str]) -> None:
    """Atomically replace only the given partition values (e.g. one order_date).

    A plain mode("overwrite") would wipe every other date in the table.
    """
    if not values:
        return
    in_list = ", ".join(f"'{v}'" for v in sorted(set(values)))
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy(partition_col)
        .option("replaceWhere", f"{partition_col} IN ({in_list})")
        .save(path)
    )


def scd2_merge(
    spark: SparkSession,
    updates: DataFrame,
    path: str,
    key: str,
    tracked_cols: Sequence[str],
    effective_col: str,
    sk_col: str = "sk",
) -> None:
    """SCD Type 2 in a single atomic MERGE.

    For each incoming key:
      - attributes unchanged    -> nothing happens
      - attributes changed      -> current row is closed (valid_to, is_current=false)
                                   and a new current row is inserted
      - brand new key           -> inserted as current

    Classic trick: the changed rows appear twice in the MERGE source, once with
    their real key (matches -> close the old row) and once with a NULL merge key
    (never matches -> insert the new version).
    """
    from delta.tables import DeltaTable

    hashed = updates.withColumn(
        "row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("∅"))
                                              for c in tracked_cols]), 256)
    )
    new_rows = (
        hashed.withColumn("valid_from", F.col(effective_col).cast("timestamp"))
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn(sk_col, F.xxhash64(F.col(key), F.col("valid_from")))  # surrogate key per version
        .drop(effective_col)
    )

    if not table_exists(spark, path):
        new_rows.write.format("delta").mode("overwrite").save(path)
        return

    target = DeltaTable.forPath(spark, path)
    current = target.toDF().where("is_current").select(key, F.col("row_hash").alias("_old_hash"))

    changed = (
        new_rows.join(current, key, "inner")
        .where(F.col("row_hash") != F.col("_old_hash"))
        .drop("_old_hash")
    )
    staged = changed.withColumn("_merge_key", F.lit(None).cast(new_rows.schema[key].dataType)).unionByName(
        new_rows.withColumn("_merge_key", F.col(key))
    )

    insert_values = {c: f"s.`{c}`" for c in new_rows.columns}
    (
        target.alias("t")
        .merge(staged.alias("s"), f"t.`{key}` = s._merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash",
            set={"is_current": "false", "valid_to": "s.valid_from"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
