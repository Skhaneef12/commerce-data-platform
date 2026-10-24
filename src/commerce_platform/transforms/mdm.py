"""Customer Master Data Management: one golden record per real-world customer.

Inputs: ERP customers (system of record for billing) and CRM contacts (marketing).
The same person usually exists in both, written differently.

1. Standardize  emails (trim, lower), phones (digits only, last 10), names
2. Match        deterministic rules, applied transitively:
                  R1  same normalized email
                  R2  same normalized phone AND same last name
                Records linked by any chain of rules end up in one cluster
                (label propagation: repeat "take the smallest id in my group"
                until nothing changes).
3. Survive      build the golden record attribute by attribute:
                  names, country, segment  -> ERP first (trusted), else CRM
                  email, phone             -> most recently updated non-null value
4. Crosswalk    every source id -> master_customer_id, so facts from any system
                join to one customer.

The master id is stable: it comes from the ERP id when the cluster has one
(MC-E<id>), otherwise from the smallest CRM id (MC-C<id>).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

SOURCE_PRIORITY = {"ERP": 1, "CRM": 2}
MAX_ITERATIONS = 6


def normalize_email(col: Column) -> Column:
    e = F.lower(F.trim(col))
    return F.when(e.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"), e)


def normalize_phone(col: Column) -> Column:
    """Digits only, then the last 10 (drops +1 / 001 / 00 prefixes). Too short -> null."""
    digits = F.regexp_replace(col, r"\D", "")
    return F.when(F.length(digits) >= 10, F.substring(digits, -10, 10))


def normalize_name(col: Column) -> Column:
    return F.nullif(F.upper(F.regexp_replace(F.trim(col), r"[^A-Za-z]", "")), F.lit(""))


def unify_sources(erp: DataFrame, crm: DataFrame) -> DataFrame:
    """Stack both systems into one schema with match keys."""
    cols = ["source_system", "source_id", "first_name", "last_name", "email", "phone", "country_code",
            "segment", "source_updated_at"]
    e = erp.select(
        F.lit("ERP").alias("source_system"), F.col("customer_id").cast("string").alias("source_id"),
        "first_name", "last_name", "email", "phone", "country_code", "segment",
        F.col("updated_at").alias("source_updated_at"),
    )
    c = crm.select(
        F.lit("CRM").alias("source_system"), F.col("crm_id").alias("source_id"),
        "first_name", "last_name", "email", "phone", "country_code",
        F.lit(None).cast("string").alias("segment"),
        F.col("last_modified").alias("source_updated_at"),
    )
    return (
        e.select(cols).unionByName(c.select(cols))
        .withColumn("record_key", F.concat_ws(":", "source_system", "source_id"))
        .withColumn("email_key", normalize_email(F.col("email")))
        .withColumn("phone_norm", normalize_phone(F.col("phone")))
        .withColumn("phone_key", F.when(
            F.col("phone_norm").isNotNull() & normalize_name(F.col("last_name")).isNotNull(),
            F.concat_ws("|", F.col("phone_norm"), normalize_name(F.col("last_name"))),
        ))
    )


def _group_min(df: DataFrame, key: str) -> Column:
    """Smallest cluster id among rows sharing `key`; rows with a null key keep their own."""
    w = Window.partitionBy(key)
    return F.when(F.col(key).isNull(), F.col("cluster")).otherwise(F.min("cluster").over(w))


def cluster_records(records: DataFrame, max_iterations: int = MAX_ITERATIONS) -> DataFrame:
    """Transitive matching via label propagation over the match keys."""
    df = records.withColumn("cluster", F.col("record_key"))
    for _ in range(max_iterations):
        nxt = df.withColumn("_c1", _group_min(df, "email_key"))
        nxt = nxt.withColumn("cluster", F.col("_c1")).drop("_c1")
        nxt = nxt.withColumn("cluster", _group_min(nxt, "phone_key"))
        nxt = nxt.localCheckpoint()  # cut the growing plan lineage each iteration
        changed = nxt.join(df.select("record_key", F.col("cluster").alias("_prev")), "record_key") \
            .where(F.col("cluster") != F.col("_prev")).limit(1).count()
        df = nxt
        if changed == 0:
            break
    return df


def master_ids(clustered: DataFrame) -> DataFrame:
    """Stable master id per cluster: ERP id if present, else smallest CRM id."""
    w = Window.partitionBy("cluster")
    erp_id = F.min(F.when(F.col("source_system") == "ERP", F.col("source_id").cast("long"))).over(w)
    crm_id = F.min(F.when(F.col("source_system") == "CRM", F.col("source_id"))).over(w)
    return clustered.withColumn(
        "master_customer_id",
        F.when(erp_id.isNotNull(), F.concat(F.lit("MC-E"), erp_id.cast("string")))
        .otherwise(F.concat(F.lit("MC-C"), crm_id)),
    )


def golden_records(with_ids: DataFrame) -> DataFrame:
    """Survivorship rules -> one row per master_customer_id."""
    prio = F.when(F.col("source_system") == "ERP", 1).otherwise(2)
    by_trust = Window.partitionBy("master_customer_id").orderBy(prio, F.col("source_updated_at").desc()) \
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    by_recency = Window.partitionBy("master_customer_id").orderBy(F.col("source_updated_at").desc()) \
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    def trusted(c: str) -> Column:
        return F.first(F.col(c), ignorenulls=True).over(by_trust)

    def recent(c: str) -> Column:
        return F.first(F.col(c), ignorenulls=True).over(by_recency)

    return (
        with_ids.select(
            "master_customer_id",
            trusted("first_name").alias("first_name"),
            trusted("last_name").alias("last_name"),
            recent("email_key").alias("email"),
            recent("phone_norm").alias("phone"),
            trusted("country_code").alias("country_code"),
            trusted("segment").alias("segment"),
            F.max("source_updated_at").over(Window.partitionBy("master_customer_id")).alias("updated_at"),
            F.count(F.lit(1)).over(Window.partitionBy("master_customer_id")).alias("source_record_count"),
            F.max(F.when(F.col("source_system") == "ERP", 1).otherwise(0))
            .over(Window.partitionBy("master_customer_id")).cast("boolean").alias("is_erp_customer"),
        )
        .dropDuplicates(["master_customer_id"])
    )


def crosswalk(with_ids: DataFrame) -> DataFrame:
    return with_ids.select("source_system", "source_id", "master_customer_id",
                           F.col("source_updated_at"), F.current_timestamp().alias("matched_at"))


def run_mdm(erp: DataFrame, crm: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(customer_master, customer_xref)."""
    with_ids = master_ids(cluster_records(unify_sources(erp, crm))).cache()
    return golden_records(with_ids), crosswalk(with_ids)
