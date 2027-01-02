# Architecture — Real-Time Analytics Ingestion

## 1. The shape of the problem

Analytics ingestion has an unusual profile that drives every decision here:

| Property | Consequence |
|---|---|
| Write rate vastly exceeds read rate | Optimise the write path; readers can pay more |
| Individual events are nearly worthless | Per-event durability is not worth its latency cost |
| Aggregates are the product | Aggregate early, at write time, not at query time |
| Load is spiky and client-controlled | Overload is normal operation, not an exception |
| Clients have unreliable clocks and buffer offline | Event time and arrival time genuinely differ |
| One bad client can produce pathological data | Cardinality must be bounded defensively |

Notice how different this is from the order pipeline in App 2 of this portfolio. There, losing one
message is a lost order and the system pays a transactional outbox to prevent it. Here, losing 0.01%
of impressions is invisible in every report, and paying outbox-level durability per event would cap
throughput at a small fraction of what is needed. **Same engineer, same stack, opposite trade —
because the workloads have opposite requirements.**

## 2. Pipeline

```
   HTTP POST /v1/events  (batch of up to 1000)
            │
            │  virtual threads: thousands of concurrent short blocking requests
            ▼
   ┌──────────────────────┐
   │  IngestController    │  validate → clamp event time → sanitise dimensions
   └──────────┬───────────┘
              ▼
   ┌──────────────────────┐
   │  CardinalityGuard    │  bound distinct values per (tenant, dimension)
   └──────────┬───────────┘
              ▼
   ┌──────────────────────┐   FULL ──► 503 + Retry-After   (load shedding)
   │  EventBuffer         │
   │  ArrayBlockingQueue  │   ◄── bounded: memory is fixed at startup
   └──────────┬───────────┘
              │  ◄── HTTP thread returns HERE. 202 Accepted.
              ▼
   ┌──────────────────────┐
   │  IngestPipeline      │  N platform-thread workers, batched drain
   └────┬────────────┬────┘
        ▼            ▼
 ┌─────────────┐  ┌──────────────────┐
 │ RollupEngine│  │  Kafka (raw)     │  best-effort forensic stream
 │ in-memory   │  │  acks=1, snappy  │
 │ tumbling    │  └──────────────────┘
 │ windows     │
 └──────┬──────┘
        │  flush closed windows every 10s
        ▼
 ┌──────────────────────────────────┐
 │  Postgres event_rollup           │
 │  RANGE partitioned by time       │
 │  UPSERT merge (idempotent)       │
 └──────────────┬───────────────────┘
                ▼
      GET /v1/query/timeseries | /breakdown
```

## 3. Backpressure and load shedding

### The unbounded queue trap

The instinctive design uses an unbounded queue so "ingest never blocks":

```java
BlockingQueue<Event> queue = new LinkedBlockingQueue<>();   // no capacity argument
queue.put(event);                                           // never fails
```

This does not remove backpressure. It defers it, and converts a recoverable condition into a fatal
one:

```
consumers fall behind
   → queue grows
   → heap fills
   → GC runs more often, then continuously
   → latency collapses (still accepting!)
   → OutOfMemoryError
   → process dies, taking every buffered event with it
```

The system serves minutes of unacceptable latency and *then* loses 100% of its in-flight data.

### The bounded alternative

```java
new ArrayBlockingQueue<>(100_000);            // memory fixed at startup
queue.offer(event, 50, MILLISECONDS);         // returns false instead of growing
```

Full buffer means an immediate, explicit decision: **shed load, tell the client, stay alive.**

- Shedding 5% of traffic for 30 seconds is far better than losing 100% for 5 minutes.
- The 50ms offer timeout absorbs ordinary jitter without letting an HTTP thread park indefinitely.
- `Retry-After` turns rejection into cooperative backoff instead of a synchronised retry storm.

**Partial success is a first-class outcome.** A 1000-event batch that fills the buffer at event 700
returns `207` with `accepted: 700`, so the client resends 300 rather than 1000.

### Health reporting

High saturation reports `OUT_OF_SERVICE`, never `DOWN`. If the liveness probe went DOWN under load,
the orchestrator would kill the pod — destroying its buffer and shifting its traffic onto pods that
are already struggling. That is a cascading failure caused by the health check itself.
`OUT_OF_SERVICE` lets readiness pull the instance from the load balancer to drain, then return it.

## 4. Cardinality control

Aggregation cost is proportional to distinct dimension **combinations**, and combinations multiply:

```
country(200) x device(5) x campaign(1000)  =     1,000,000 buckets   fine
... x user_id(10,000,000)                  = 10^13 buckets           fatal
```

One client bug — a request id, session id, or cache-busted URL used as a dimension — makes every
event its own bucket. Pre-aggregation stops working, the in-memory map grows without bound, the
flush writes one row per event, and the process dies. **This is always a data-shape problem, never
a traffic-volume problem**, which is why no amount of scaling fixes it.

### Policy: replace, never reject

Values beyond the limit are rewritten to `__other__`:

```
country=US            → country=US          (within budget)
user_id=abc-123-xyz   → user_id=__other__   (budget exhausted)
```

**Totals stay correct.** An impression count must never fall because someone shipped a bad
dimension. Dropping the event would sacrifice a real measurement to protect a grouping detail;
collapsing sacrifices only the granularity of that one breakdown.

Names are bounded as well: 50 per tenant, and names or values over 256 characters are not kept. A
name past the limit is dropped from the event, which still counts towards every total.

The size check is deliberately unsynchronised, so a few threads can push the set slightly past the
limit. That is intentional: locking this path would serialise every event in the service to save a
handful of map entries. The guarantee is that growth is bounded at the order-of-magnitude level, and
`CardinalityGuardTest#staysBoundedUnderConcurrency` asserts exactly that — 32,000 distinct values
offered against a limit of 100 leaves fewer than 200 tracked.

## 5. Windowing

### Event time, not arrival time

```
Event actually occurred:  10:00:30   ← windows are keyed on THIS
Phone was offline until:  10:03:00
Event arrives:            10:03:05

Windowed by arrival time  → lands in 10:03. The 10:00 minute is wrong AND 10:03 is wrong.
Windowed by event time    → lands in 10:00. Both minutes are correct.
```

A client that buffers an hour of events offline would otherwise dump them all into one minute,
creating a phantom spike and an equally phantom trough.

### Tumbling windows

```java
Math.floorDiv(epochMillis, windowMillis) * windowMillis
```

`floorDiv`, not `/`. Integer division truncates toward zero, so a pre-epoch instant would floor to
the window *after* the one it belongs to. Every instant maps to exactly one window; windows tile the
timeline with no gaps and no overlap.

### The grace period, and why it is a real trade-off

```
window 10:00-10:01                          grace 5m
├──────────────────┤                        │
                   ├────────────────────────┤
                   window closed            no longer flushable... but still ACCEPTING
                                            │
                                   10:06 ───┴──► now flushable, and now closed to late events
```

Two conditions govern a window, and they are mutually exclusive by construction:

```
flushable   only once   windowEnd < now - grace
acceptable  only while  windowEnd + grace > now
```

A window can never be simultaneously open for late arrivals and ready to flush — correctly so.
Longer grace means more late data captured but staler dashboards; shorter means fresher numbers that
may be quietly revised. Events past the grace period are **counted** in
`analytics.rollup.dropped_late` and dropped: silently discarding them would hide a client clock or
buffering problem that would otherwise only show up as unexplained missing data.

### Dimension identity

Bucket keys use a `TreeMap`, so `{a=1,b=2}` and `{b=2,a=1}` hash identically. With an
insertion-ordered map, one logical group would split into two buckets — a permanent, silent
undercount that is extremely difficult to notice. The same canonical ordering makes the database's
`md5(dimensions::text)` hash stable, which is what lets the `ON CONFLICT` clause match.

### Removal must be atomic

```java
Aggregate aggregate = openWindows.remove(key);   // atomic take
```

Reading the value and then removing it as two steps would silently drop any increment landing in
between — a small, permanent, effectively undebuggable undercount.

## 6. Storage

### Why pre-aggregate

Storing raw events and computing `GROUP BY` at query time does not scale: one day at 10k events/sec
is 864 million rows scanned per dashboard panel refresh. Rolling up on the write path collapses
those into one row per (window, dimension combination) — typically several orders of magnitude — and
turns an unbounded scan into an indexed range read. The cost is paid once at write instead of
repeatedly at read.

**The trade:** granularity becomes fixed. One-minute buckets can never answer a per-second question,
and a dimension not in the key cannot be filtered on later. Raw events are therefore still published
to Kafka in parallel: **rollups serve dashboards, raw events serve forensics.**

### Partitioning

`PARTITION BY RANGE (window_start)` buys three things:

1. **Pruning** — a query for today scans one partition, not the whole table.
2. **Smaller hot indexes** — each partition has its own, so the working set stays cached.
3. **O(1) retention** — `DROP TABLE` on an old partition is instant. `DELETE FROM ... WHERE
   window_start < x` writes a tombstone per row, bloats the table, and needs a `VACUUM` competing
   with live traffic.

Point 3 alone justifies it: retention on a large unpartitioned table is genuinely painful, and it is
a problem that only appears once you already have too much data to fix comfortably.

A `DEFAULT` partition catches unprovisioned dates. Without one, a missed partition-creation job
becomes an **ingest outage**; with one it becomes a warning signal (rows landing in default).

### Idempotent UPSERT

```sql
ON CONFLICT (tenant_id, event_type, window_start, dimensions_hash) DO UPDATE SET
    event_count = event_rollup.event_count + EXCLUDED.event_count,
    value_min   = LEAST(event_rollup.value_min, EXCLUDED.value_min),
    value_max   = GREATEST(event_rollup.value_max, EXCLUDED.value_max)
```

The same logical window is legitimately written more than once — a late event reopens a bucket after
its first flush, and a retry replays a batch. Plain `INSERT` throws on the duplicate key and loses
the increment; `DO NOTHING` silently discards the late data. **Merging is the only option that is
both retry-safe and correct for late arrivals.**

`dimensions_hash` is a `GENERATED ALWAYS AS (md5(dimensions::text)) STORED` column because a UNIQUE
index cannot be built on `jsonb` directly, and comparing whole JSON documents would be slow and
order-dependent.

## 7. Threading

| Layer | Thread type | Why |
|---|---|---|
| Servlet / ingest | **Virtual** | Thousands of concurrent, short-lived, mostly-blocking requests. Each no longer pins a platform thread, so concurrency is bounded by memory rather than a 200-thread pool. |
| Pipeline workers | **Platform** | A handful of long-lived workers doing CPU-bound aggregation with batched I/O — exactly what platform threads are already good at. |

Using virtual threads everywhere is cargo cult. They help when threads are numerous and mostly
blocked; they add nothing for a fixed pool of CPU-bound workers. Choosing correctly per layer is the
actual skill.

`LongAdder`/`DoubleAdder` rather than `AtomicLong` for counters: under contention an `AtomicLong`
has every thread CAS-looping on one cache line, so throughput collapses as cores increase. Adders
keep per-thread cells and sum on read — a more expensive read for a far cheaper write, which is the
right trade for a counter written millions of times and read once per flush.

## 8. Durability posture

Events acknowledged with `202` are **buffered, not persisted**. A hard kill loses the buffer.

This is stated plainly because it is a deliberate choice, not an oversight:

| | This service | App 2 (orders) |
|---|---|---|
| Loss tolerance | ~0.01% invisible in reports | zero — a lost order is lost revenue |
| Mechanism | in-memory bounded buffer | transactional outbox |
| Ack latency | sub-millisecond | one database transaction |
| Ceiling | very high | bounded by database write rate |

`@PreDestroy` drains the buffer and flushes every open window on graceful shutdown, so a rolling
deploy does not lose recent data — without it, every deployment would leave an unexplained dip in
the dashboard.

## 9. Known limitations

- **Rollup state is per-instance.** Two instances aggregate the same window independently; the
  UPSERT merges their contributions correctly, but a hard crash loses that instance's open windows.
  Kafka Streams with a changelog-backed state store would make this durable at the cost of
  substantially more operational complexity.
- **No exact distinct counts.** `COUNT(DISTINCT user)` is impossible from pre-aggregated rows.
  HyperLogLog sketches per bucket would give approximate distincts within ~2%.
- **Postgres, not a columnar store.** ClickHouse or Druid would be markedly faster for wide scans.
  Postgres is chosen for operational simplicity; the rollup design is storage-agnostic and the
  writer is the only component that would change.
- **Fixed windows.** Multi-resolution rollups (1m, 1h, 1d) would need a cascading rollup job.

## 10. Decision summary

| Decision | Alternative rejected | Reasoning |
|---|---|---|
| Bounded queue + shed | unbounded queue | Deferred backpressure becomes an OOM after latency has already collapsed |
| Collapse to `__other__` | drop the event | Totals must never fall because of a bad dimension |
| Event time windowing | arrival time | Offline clients would create phantom spikes and troughs |
| `TreeMap` dimension keys | insertion-ordered map | Otherwise one logical group silently splits in two |
| `floorDiv` | integer division | Truncation toward zero is wrong before the epoch |
| Pre-aggregate on write | `GROUP BY` at query time | Turns an 864M-row scan into an indexed range read |
| Publish raw events too | rollups only | Preserves a forensic path when granularity is insufficient |
| Range partitioning | plain table | `DROP TABLE` retention instead of `DELETE` + `VACUUM` |
| UPSERT merge | `INSERT` / `DO NOTHING` | Only merge is both retry-safe and correct for late data |
| `acks=1` for raw stream | `acks=all` | Rollups are recorded in-process first; telemetry does not warrant ISR latency |
| Virtual threads at the edge only | everywhere | They help blocked threads, not CPU-bound workers |
| `LongAdder` | `AtomicLong` | Write-heavy counters must not contend on one cache line |
| `JdbcTemplate` batch | JPA | No object graph; dirty-checking would be pure overhead per row |
| `OUT_OF_SERVICE` on saturation | `DOWN` | `DOWN` makes the orchestrator kill overloaded pods and cascade the failure |
