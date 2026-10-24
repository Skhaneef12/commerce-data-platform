# Spark Optimization Playbook

Every technique below is used in the pipeline. Run `make benchmark` (or
`commerce-job benchmark --env dev`) to measure them on your machine; results go to
`<lake>/_benchmarks/results.md`.

## 1. Read less data

| Technique | Where | Notes |
|---|---|---|
| **Partition pruning** | `build_silver` filters bronze on `_ingest_date`; `build_gold` filters `order_date` | Filter on the partition column itself. `date_format(order_date, ...) = '...'` hides it and scans every partition. The benchmark shows the file counts. |
| **Column pruning** | mappings select only mapped columns | Parquet/Delta read only the needed columns |
| **Data skipping + Z-order** | `optimize_tables`: `ZORDER BY master_customer_id` on the fact | Delta keeps min/max stats per file; Z-ordering clusters values so customer lookups skip most files |
| **JDBC predicate pushdown** | `incremental_query` runs `WHERE UPDATED_AT > ...` in Oracle | Only changed rows cross the network |
| **Parallel JDBC reads** | `read_oracle(..., partition_col=ORDER_ID)` | Bounds query, then `numPartitions` range reads instead of one long single-threaded read |
| **fetchsize** | 10,000 | Oracle's default of 10 rows per round trip is very slow |

## 2. Shuffle less

| Technique | Where | Notes |
|---|---|---|
| **Broadcast join** | `fact_order_lines` broadcasts `dim_product` | Ships the small table to every executor, so the large side is never shuffled. `autoBroadcastJoinThreshold` is raised to 20 MB |
| **Pre-aggregation** | `agg_daily_revenue` | BI reads thousands of rows, not millions |
| **Shuffle partitions sized to the data** | config `spark.shuffle_partitions` (8 local, 64 staging, 200 prod) | 200 partitions on small data means hundreds of tiny tasks |
| **AQE coalescing** | `spark.sql.adaptive.enabled=true` | Merges small post-shuffle partitions at runtime |

## 3. Handle skew

The synthetic data is deliberately skewed: 5% of customers place about 30% of orders.

| Technique | Notes |
|---|---|
| **AQE skew join** (`spark.sql.adaptive.skewJoin.enabled`) | Splits oversized shuffle partitions automatically. Try it first: no code change |
| **Salting** | Add a random salt (0..N-1) to the hot side and explode the other side N times; join on (key, salt). Used when AQE can't help, e.g. skewed aggregations. See `bench_skew` |
| **Broadcast** | If one side is small, skew stops mattering because there's no shuffle |

How to spot skew: in the Spark UI, one task in a stage runs far longer than the median, or its
"Shuffle Read Size" is far above the others.

## 4. Write well

| Technique | Where | Notes |
|---|---|---|
| **Compaction (`OPTIMIZE`)** | weekly `optimize_tables` | Streaming and frequent MERGEs create many small files; compaction cuts file-open overhead |
| **Optimized writes** | Databricks `spark.databricks.delta.optimizeWrite.enabled` | Fewer, larger files at write time |
| **`replaceWhere`** | gold facts | Rewrites only the affected date partitions |
| **MERGE source dedup** | `latest_per_key` before every MERGE | MERGE fails if two source rows match one target row, and dedup also shrinks the MERGE |
| **`VACUUM` retention 7 days** | `optimize_tables` | Frees storage without breaking time travel or running readers |

## 5. Don't recompute

* `.cache()` only when a DataFrame is reused (e.g. the fact is written to two tables and counted), then
  `unpersist()`.
* `localCheckpoint()` in the MDM label-propagation loop cuts a lineage that would otherwise grow every
  iteration.
* Avoid Python UDFs: every function in the pipeline is a built-in Spark SQL function, so data never
  leaves the JVM.

## Reading a slow job: checklist

1. Spark UI → **SQL tab**: which join strategy ran? Any unexpected `SortMergeJoin` on a small table?
2. **Stages tab**: is one task much slower (skew)? Is "Spill (disk)" high (too few partitions or too little memory)?
3. **Scan node**: "number of files read" / "size of files read". Was pruning applied?
4. Check `spark.sql.shuffle.partitions` vs the data size (target roughly 100–200 MB per partition).
5. Look for `collect()`, `count()` in loops, or UDFs in the code.
