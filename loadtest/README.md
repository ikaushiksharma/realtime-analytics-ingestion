# Load testing

```bash
docker compose up -d --build
k6 run loadtest/ingest-load.js

# while it runs, watch the two numbers that actually matter:
watch -n1 'curl -s localhost:8080/admin/pipeline'
```

## Reporting the result honestly

The defensible form of the claim states its conditions:

> Sustained **N events/sec** at **p99 X ms** ingest latency, on 2 vCPU / 2 GB, single instance,
> single Postgres, 3 tenants x 8 countries x 4 devices x 50 campaigns, over a 60s hold, with buffer
> depth flat and zero shed.

Every clause matters. "50k events/sec" with no hardware, no hold duration, and a rising queue is not
a throughput number — it is an acceptance-rate number, and an interviewer will find the difference
in about two questions.

## The metrics to watch

| Metric | Healthy | What it means when it is not |
|---|---|---|
| `analytics_buffer_depth` | flat and low | **Rising = the pipeline is behind.** You are measuring the queue, not the throughput. |
| `analytics_events_shed_total` | 0 during the hold | Load shedding engaged; you have found the real ceiling |
| `analytics_rollup_open_windows` | stable | Growing without bound almost always means a cardinality explosion |
| `analytics_cardinality_collapsed_total` | 0 in this test | The guard fired — your test data is too random, not the service's fault |
| `analytics_ingest_duration` p99 | < 250ms | Buffer contention or GC pressure |
| `analytics_rollup_rows_written_total` | << events accepted | This ratio **is** the compression ratio, and it is the headline result |

## Finding the actual ceiling

Raise the arrival rate until `analytics_buffer_depth` stops returning to zero between flushes. That
is the point where consumption is no longer keeping up with ingestion, and it — not the point at
which requests start failing — is the true sustainable throughput.

## Knobs worth experimenting with

| Setting | Effect |
|---|---|
| `analytics.pipeline.workers` | More drain parallelism. Beyond core count it costs context switches, not throughput. |
| `analytics.ingest.batch-size` | Bigger batches amortise Kafka round trips; too big adds latency and heap churn. |
| `analytics.ingest.queue-capacity` | Absorbs longer bursts, at the cost of more heap and later shedding. |
| `analytics.rollup.window-size` | Larger windows compress far harder but coarsen query granularity permanently. |
| `spring.threads.virtual.enabled` | Turn it off and compare: the difference is the point of using it. |
