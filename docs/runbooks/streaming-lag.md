# Runbook: streaming consumer lag

**Alert:** `StreamingConsumerLagHigh` (`commerce_stream_offsets_behind_latest` > 100k for 10 min).

1. **Batch duration vs trigger interval** (Grafana): if micro-batches take longer than the trigger
   (30 s local, 1 min Azure), the job falls behind.
2. **Common causes and fixes**
   * Traffic spike: `maxOffsetsPerTrigger` caps each batch; lag drains after the spike. Raise the cap only
     if batches are fast.
   * State growth: check watermarks are set on every stateful operator (sessions, dedup); state size is
     visible in the Spark UI Structured Streaming tab.
   * Small files in bronze slow the Delta source: run `optimize_tables` (or enable optimized writes).
   * Under-provisioned: more Kafka/Event Hubs partitions + more cores. Parallelism is capped by the partition count.
3. If lag keeps growing while batches are fast, check for a partition that isn't consumed
   (Kafka broker issue) and producer key skew.
