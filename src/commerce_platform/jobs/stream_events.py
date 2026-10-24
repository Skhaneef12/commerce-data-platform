"""Kafka -> bronze -> silver, running continuously (Spark Structured Streaming).

    commerce-job stream_events --env docker

Three streaming queries:
  1. kafka_bronze    both topics -> bronze/kafka_events (raw, replayable)
  2. sessions        bronze clicks -> watermark + session_window -> silver/customer_sessions
  3. order_status    bronze order events -> dedup within watermark -> foreachBatch MERGE
                     -> silver/order_status (newest event per order wins, any arrival order)

Exactly-once: each query has its own checkpoint (source offsets + state) and
writes to a transactional Delta sink. The foreachBatch MERGE is idempotent, so
replaying a micro-batch after a crash changes nothing.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQueryListener

from commerce_platform.io.delta import merge_upsert, table_exists
from commerce_platform.jobs.base import JobContext, job_context
from commerce_platform.metrics import JobMetrics
from commerce_platform.transforms import events as ev


class MetricsListener(StreamingQueryListener):
    """Pushes per-micro-batch progress to Prometheus (input rate, batch time, Kafka lag)."""

    def __init__(self, metrics: JobMetrics):
        self.metrics = metrics

    def onQueryStarted(self, event):  # noqa: N802 (Spark API names)
        pass

    def onQueryProgress(self, event):  # noqa: N802
        p = event.progress
        name = p.name or "unnamed"
        self.metrics.stream_rate.labels(query=name).set(p.inputRowsPerSecond or 0)
        self.metrics.stream_batch_ms.labels(query=name).set(p.batchDuration or 0)
        for src in p.sources:
            behind = (src.metrics or {}).get("maxOffsetsBehindLatest")
            if behind is not None:
                self.metrics.stream_behind.labels(query=name).set(float(behind))
        self.metrics.push()

    def onQueryIdle(self, event):  # noqa: N802
        pass

    def onQueryTerminated(self, event):  # noqa: N802
        pass


def kafka_options(ctx: JobContext) -> dict[str, str]:
    k = ctx.cfg.kafka
    opts = {
        "kafka.bootstrap.servers": k.bootstrap,
        "subscribe": f"{k.clicks_topic},{k.order_events_topic}",
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": str(k.max_offsets_per_trigger),  # back-pressure
        "failOnDataLoss": "false",
    }
    conn_env = ctx.cfg.raw["kafka"].get("eventhubs_connection_env")
    if conn_env:  # Azure Event Hubs exposes a Kafka endpoint secured with SASL_SSL
        import os

        conn = os.environ.get(conn_env, "")
        module = ("kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"
                  if "DATABRICKS_RUNTIME_VERSION" in os.environ
                  else "org.apache.kafka.common.security.plain.PlainLoginModule")
        opts |= {
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": f'{module} required username="$ConnectionString" password="{conn}";',
        }
    return opts


def ensure_bronze_table(ctx: JobContext, path: str) -> None:
    """Delta streaming sources need the table to exist before the query starts."""
    if not table_exists(ctx.spark, path):
        empty = ctx.spark.createDataFrame([], ev.kafka_to_bronze(
            ctx.spark.createDataFrame([], "topic string, partition int, offset long, key binary, "
                                          "value binary, timestamp timestamp")).schema)
        empty.write.format("delta").partitionBy("_ingest_date").save(path)


def main(argv=None) -> None:
    with job_context("stream_events", argv) as ctx:
        cfg, spark = ctx.cfg, ctx.spark
        spark.streams.addListener(MetricsListener(ctx.metrics))
        bronze_path = ctx.table("bronze.kafka_events")
        ckpt = cfg.lake.checkpoints
        trigger = {"processingTime": cfg.streaming.trigger_interval}
        ensure_bronze_table(ctx, bronze_path)

        # 1) Kafka -> bronze
        (spark.readStream.format("kafka").options(**kafka_options(ctx)).load()
         .transform(ev.kafka_to_bronze)
         .writeStream.queryName("kafka_bronze").format("delta").outputMode("append")
         .partitionBy("_ingest_date").option("checkpointLocation", f"{ckpt}/kafka_bronze")
         .trigger(**trigger).start(bronze_path))

        bronze = spark.readStream.format("delta").load(bronze_path)

        # 2) clicks -> sessions
        clicks = ev.parse_clicks(bronze.where(bronze.topic == cfg.kafka.clicks_topic))
        (ev.sessionize(clicks, cfg.streaming.session_gap, cfg.streaming.watermark)
         .writeStream.queryName("customer_sessions").format("delta").outputMode("append")
         .option("checkpointLocation", f"{ckpt}/customer_sessions")
         .trigger(**trigger).start(ctx.table("silver.customer_sessions")))

        # 3) order events -> latest status per order (MERGE)
        status_path = ctx.table("silver.order_status")
        order_events = (
            ev.parse_order_events(bronze.where(bronze.topic == cfg.kafka.order_events_topic))
            .withWatermark("event_time", cfg.streaming.watermark)
            .dropDuplicatesWithinWatermark(["event_id"])  # bounded state, unlike plain dropDuplicates
        )

        def upsert_status(batch: DataFrame, batch_id: int) -> None:
            merge_upsert(spark, ev.latest_status_per_order(batch), status_path,
                         keys=["order_id"], sequence_col="status_ts")

        (order_events.writeStream.queryName("order_status").foreachBatch(upsert_status)
         .option("checkpointLocation", f"{ckpt}/order_status").trigger(**trigger).start())

        ctx.log.info("streaming queries started", extra={"queries": [q.name for q in spark.streams.active]})
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
