"""Spark optimization benchmarks: measure, don't guess.

    commerce-job benchmark --env dev [--rows 4000000]

Each experiment runs the same query with and without one technique and prints
wall time plus the physical evidence (join strategy, files scanned, file count):

  1. Broadcast join          small dimension broadcast vs sort-merge join (shuffle)
  2. Partition pruning       filter on the partition column vs on a derived value
  3. Skewed join             one hot key: AQE skew join off / on / manual salting
  4. Small files             200 tiny files vs after OPTIMIZE (compaction)

Results are machine-dependent, so they're written to <lake>/_benchmarks/results.md
when you run it, not hard-coded in the docs. See docs/spark-optimization.md for
when each technique applies.
"""
from __future__ import annotations

import time
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_platform.jobs.base import job_context


@contextmanager
def conf(spark: SparkSession, **settings: str):
    """Temporarily change Spark SQL settings, restoring the previous values afterwards."""
    old = {k: spark.conf.get(k, None) for k in settings}
    for k, v in settings.items():
        spark.conf.set(k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)


def timed(action) -> float:
    start = time.perf_counter()
    action()
    return round(time.perf_counter() - start, 2)


def join_strategy(df: DataFrame) -> str:
    plan = df._jdf.queryExecution().executedPlan().toString()
    for name in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin"):
        if name in plan:
            return name
    return "?"


def fact_df(spark: SparkSession, rows: int, hot_share: float = 0.0) -> DataFrame:
    df = spark.range(rows).withColumn("amount", (F.rand(7) * 100).cast("decimal(10,2)"))
    key = (F.col("id") % 5000)
    if hot_share:
        key = F.when(F.rand(3) < hot_share, F.lit(0)).otherwise(key)
    return df.withColumn("customer_id", key.cast("long")).withColumn(
        "order_date", F.date_add(F.lit("2026-08-01"), (F.col("id") % 60).cast("int")))


def bench_broadcast(spark, rows) -> list[tuple]:
    fact = fact_df(spark, rows)
    dim = spark.range(5000).withColumnRenamed("id", "customer_id").withColumn("segment", F.lit("SMB"))
    out = []
    with conf(spark, **{"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.enabled": "false"}):
        q = fact.join(dim, "customer_id").groupBy("segment").agg(F.sum("amount"))
        out.append(("broadcast", "sort-merge join (no broadcast)", timed(q.collect), join_strategy(q)))
        q2 = fact.join(F.broadcast(dim), "customer_id").groupBy("segment").agg(F.sum("amount"))
        out.append(("broadcast", "broadcast hint on dimension", timed(q2.collect), join_strategy(q2)))
    return out


def bench_pruning(spark, rows, root) -> list[tuple]:
    path = f"{root}/pruning"
    fact_df(spark, rows).write.format("delta").mode("overwrite").partitionBy("order_date").save(path)
    t = spark.read.format("delta").load(path)
    by_part = t.where(F.col("order_date") == "2026-09-01")
    by_expr = t.where(F.date_format("order_date", "yyyy-MM-dd") == "2026-09-01")  # hides the partition column
    return [
        ("pruning", "filter wraps partition col in a function", timed(by_expr.count),
         f"{len(by_expr.inputFiles())} files"),
        ("pruning", "filter on partition column directly", timed(by_part.count),
         f"{len(by_part.inputFiles())} files"),
    ]


def bench_skew(spark, rows) -> list[tuple]:
    fact = fact_df(spark, rows, hot_share=0.5)  # half the rows belong to customer 0
    dim = spark.range(5000).withColumnRenamed("id", "customer_id") \
        .withColumn("payload", F.repeat(F.lit("x"), 200))
    base = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.shuffle.partitions": "64"}
    out = []
    with conf(spark, **base, **{"spark.sql.adaptive.enabled": "false"}):
        q = fact.join(dim, "customer_id").agg(F.count("*"))
        out.append(("skew", "no AQE (one task gets the hot key)", timed(q.collect), "SortMergeJoin"))
    with conf(spark, **base, **{"spark.sql.adaptive.enabled": "true",
                                "spark.sql.adaptive.skewJoin.enabled": "true",
                                "spark.sql.adaptive.advisoryPartitionSizeInBytes": "8m"}):
        q = fact.join(dim, "customer_id").agg(F.count("*"))
        out.append(("skew", "AQE skew join (splits hot partition)", timed(q.collect), "adaptive"))
    with conf(spark, **base, **{"spark.sql.adaptive.enabled": "false"}):
        salts = 16
        salted_fact = fact.withColumn("salt", (F.rand(11) * salts).cast("int"))
        salted_dim = dim.crossJoin(spark.range(salts).withColumnRenamed("id", "salt").withColumn(
            "salt", F.col("salt").cast("int")))
        q = salted_fact.join(salted_dim, ["customer_id", "salt"]).agg(F.count("*"))
        out.append(("skew", f"manual salting ({salts} salts)", timed(q.collect), "SortMergeJoin"))
    return out


def bench_small_files(spark, rows, root) -> list[tuple]:
    from delta.tables import DeltaTable

    path = f"{root}/small_files"
    fact_df(spark, rows // 4).repartition(200).write.format("delta").mode("overwrite").save(path)

    def query():
        spark.read.format("delta").load(path).groupBy("customer_id").agg(F.sum("amount")).count()

    before_files = len(spark.read.format("delta").load(path).inputFiles())
    t_before = timed(query)
    DeltaTable.forPath(spark, path).optimize().executeCompaction()
    after_files = len(spark.read.format("delta").load(path).inputFiles())
    return [("small files", "200 small files", t_before, f"{before_files} files"),
            ("small files", "after OPTIMIZE (compaction)", timed(query), f"{after_files} files")]


def main(argv=None) -> None:
    extra = [(("--rows",), {"type": int, "default": 4_000_000})]
    with job_context("benchmark", argv, extra, with_connectors=False) as ctx:
        spark, rows = ctx.spark, ctx.args.rows
        root = f"{ctx.cfg.lake.root}/_benchmarks"
        results = []
        for bench in (lambda: bench_broadcast(spark, rows), lambda: bench_pruning(spark, rows, root),
                      lambda: bench_skew(spark, rows), lambda: bench_small_files(spark, rows, root)):
            results += bench()
        lines = ["| Experiment | Variant | Seconds | Evidence |", "|---|---|---|---|"]
        lines += [f"| {e} | {v} | {s} | {ev} |" for e, v, s, ev in results]
        table = "\n".join(lines)
        print(table)
        for e, v, s, ev in results:
            ctx.log.info("benchmark", extra={"experiment": e, "variant": v, "seconds": s, "evidence": ev})
        if "://" not in root:
            Path(root).mkdir(parents=True, exist_ok=True)
            Path(root, "results.md").write_text(f"# Benchmark results ({rows:,} rows)\n\n{table}\n")


if __name__ == "__main__":
    main()
