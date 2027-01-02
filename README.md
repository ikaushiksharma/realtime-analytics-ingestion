# Real-Time Analytics Ingestion

A high-throughput event ingestion and aggregation service: **bounded backpressure with explicit load
shedding**, **cardinality control** to survive malformed client data, **event-time tumbling windows**
with a late-arrival grace period, and **pre-aggregated rollups** written to a time-partitioned
Postgres table.

Spring Boot 3.5, Java 21 (virtual threads at the edge), Kafka, Postgres.
**55 tests, all passing**, including concurrency and overload behaviour against real infrastructure.

---

## What it is

The backend behind a tracking pixel or analytics SDK. Clients POST batches of events; the service
accepts them in sub-millisecond time, aggregates them into time windows in memory, and periodically
writes compressed rollups that dashboards query.

## The problems it solves

### 1. Overload is normal, not exceptional

Client-driven traffic spikes are routine. The instinctive design uses an unbounded queue so ingest
"never blocks":

```java
BlockingQueue<Event> queue = new LinkedBlockingQueue<>();   // no capacity
queue.put(event);                                           // never fails
```

That does not remove backpressure — it defers it, and turns a recoverable condition into a fatal one:

```
consumers fall behind → queue grows → heap fills → GC thrashes
   → latency collapses (still accepting!) → OutOfMemoryError → every buffered event lost
```

The service serves minutes of terrible latency and *then* loses everything.

**A bounded queue makes it an explicit decision instead:** when full, return `503` with
`Retry-After` and stay alive. Shedding 5% of traffic for 30 seconds beats losing 100% for 5 minutes.
Partial batches return `207` with the exact accepted count, so a client resends 300 events rather
than 1000.

### 2. One client bug can kill the service

Aggregation cost scales with distinct dimension *combinations*, and they multiply:

```
country(200) x device(5) x campaign(1000)   =     1,000,000 buckets   fine
... x user_id(10,000,000)                   = 10^13 buckets           the process dies
```

A single `request_id` used as a dimension makes every event its own bucket. Pre-aggregation stops
working entirely and the service OOMs. **This is a data-shape problem, so scaling up never fixes it.**

The guard bounds distinct values per (tenant, dimension) and rewrites overflow to `__other__` —
**never dropping the event**. An impression count must not fall because someone shipped a bad
dimension; only that one breakdown loses granularity.

### 3. Clients have unreliable clocks and go offline

```
Event occurred:   10:00:30      ← windows key on THIS
Phone offline until 10:03:00
Event arrives:    10:03:05

by arrival time → lands in 10:03. Both 10:00 and 10:03 are now wrong.
by event time   → lands in 10:00. Both are correct.
```

Events are windowed by event time with a grace period for stragglers. Anything later is **counted**
in `analytics.rollup.dropped_late` and dropped — silent discarding would hide a client-side problem
that otherwise only appears as unexplained missing data.

### 4. Querying raw events does not scale

One day at 10k events/sec is 864 million rows scanned per dashboard refresh. Rolling up on the write
path collapses those into one row per (window, dimension combination) — an indexed range read
instead of an unbounded scan, paid once at write rather than repeatedly at read.

`IngestPipelineEndToEndTest` asserts the compression directly: **500 events become 1 row**, with the
count and sum intact.

---

## Architecture

```
  POST /v1/events (batch)
        │  virtual threads
        ▼
  CardinalityGuard ──► bound distinct values per (tenant, dimension)
        ▼
  EventBuffer (ArrayBlockingQueue, bounded) ──FULL──► 503 + Retry-After
        │  ◄── HTTP thread returns here: 202 Accepted
        ▼
  IngestPipeline workers (platform threads, batched drain)
        ├──► RollupEngine   in-memory event-time tumbling windows
        └──► Kafka (raw)    best-effort forensic stream
        ▼  flush closed windows
  Postgres event_rollup — RANGE partitioned by time, idempotent UPSERT
        ▼
  GET /v1/query/timeseries | /breakdown
```

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full failure model and decision log.

---

## Quick start

```bash
docker compose up --build     # service + Postgres + Kafka + Prometheus + Grafana

# ingest a batch
curl -X POST localhost:8080/v1/events \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: acme' \
  -d '{"events":[
        {"eventType":"impression","dimensions":{"country":"US","device":"mobile"},"value":1},
        {"eventType":"impression","dimensions":{"country":"UK","device":"desktop"},"value":1}]}'
# → 202 {"status":"accepted","accepted":2,"shed":0}

# force a flush (normally on a timer)
curl -X POST localhost:8080/admin/flush

# query
curl -H 'X-Tenant-Id: acme' \
  "localhost:8080/v1/query/timeseries?eventType=impression&from=2026-01-01T00:00:00Z&to=2030-01-01T00:00:00Z"

curl -H 'X-Tenant-Id: acme' \
  "localhost:8080/v1/query/breakdown?eventType=impression&dimension=country&from=2026-01-01T00:00:00Z&to=2030-01-01T00:00:00Z"

# operational view — buffer depth is THE leading indicator
curl localhost:8080/admin/pipeline
```

### Tests and load test

```bash
mvn clean verify              # 55 tests; Testcontainers starts real Postgres + Kafka
k6 run loadtest/ingest-load.js
```

> On Colima, point Testcontainers at its socket once:
> ```bash
> echo 'docker.host=unix\:///'"$HOME"'/.colima/default/docker.sock' > ~/.testcontainers.properties
> ```

---

## Java & engineering principles demonstrated

### Java 21 features, used where they actually help

| Feature | Where | Why it is right *there* |
|---|---|---|
| **Virtual threads** | servlet layer only | Thousands of concurrent, short-lived, blocking requests — concurrency bounded by memory, not by a 200-thread pool. |
| **Platform threads** | pipeline workers | A handful of long-lived CPU-bound workers. Virtual threads add nothing here. **Using them everywhere is cargo cult.** |
| **Records** | `AnalyticsEvent`, `WindowKey`, `WindowSnapshot` | Immutable value objects; `WindowKey` needs structural `equals`/`hashCode` to work as a map key. |
| **Compact constructor canonicalisation** | `WindowKey` | Normalises dimensions into a `TreeMap` at construction, so identity cannot depend on insertion order. |
| **Sealed-style result records** | `IngestResponse` | Accepted / partial / rejected modelled explicitly rather than by status code alone. |
| **Text blocks** | SQL throughout | Multi-line SQL that stays readable. |
| **`LongAdder` / `DoubleAdder`** | `Aggregate` | Write-heavy counters. `AtomicLong` has every thread CAS-looping on one cache line and collapses as cores rise. |

### Concurrency

- **`ArrayBlockingQueue`** — backing array allocated once, so memory cost is fixed and known at
  startup rather than growing per element like a linked queue.
- **Lock-free aggregation** — `ConcurrentHashMap.computeIfAbsent` synchronises only on a new key's
  bin; updates to an existing `Aggregate` never block. Almost every event takes the uncontended path.
- **Atomic window removal** — `map.remove(key)` returns the value in one step. Read-then-remove
  would silently drop increments landing in between: a permanent, effectively undebuggable undercount.
- **Deliberately unsynchronised cardinality check** — locking it would serialise every event in the
  service to save a handful of map entries. The bound is order-of-magnitude by design, and the test
  asserts exactly that (32,000 values offered, limit 100, fewer than 200 tracked).
- **Interrupt discipline** — every `InterruptedException` restores the flag. Swallowing it leaves
  the thread unstoppable and turns graceful shutdown into a hang.
- **`@PreDestroy` drain** — without it every rolling deploy silently loses the most recent windows.

### Data & SQL

- **Declarative range partitioning** — pruning, smaller hot indexes, and `DROP TABLE` retention
  instead of `DELETE` + `VACUUM` competing with live traffic
- **`DEFAULT` partition** — a missed maintenance job becomes a warning signal, not an ingest outage
- **`GENERATED ALWAYS AS (md5(...)) STORED`** — a `UNIQUE` index cannot be built on `jsonb` directly
- **Idempotent UPSERT with `LEAST`/`GREATEST`** — the only merge semantics that are both retry-safe
  and correct when a late event reopens an already-flushed window
- **GIN index on `jsonb`** — containment filters without a column-per-dimension schema migration
- **`JdbcTemplate.batchUpdate`** — one round trip for 1000 rows; JPA's dirty checking would be pure
  overhead on a path with no object graph
- **The `??` escape** — jsonb's `?` existence operator collides with the JDBC placeholder. A genuinely
  obscure trap that produces a baffling syntax error.

### Design principles

- **SRP** — `EventBuffer` only buffers, `CardinalityGuard` only bounds, `RollupEngine` only
  aggregates, `RollupWriter` only persists. Each is unit-testable with no Spring context.
- **DIP / injected `Clock`** — every windowing decision is a function of time, so an injectable clock
  is what makes "an event 6 minutes late is dropped" a microsecond test instead of a 6-minute one.
- **Fail-fast configuration** — `@ConfigurationProperties` + `@Validated`, so a bad tunable is a
  startup failure rather than a 3am surprise.
- **Bounded everything** — queue depth, dimension values, dimensions per event, batch size, query
  range, result rows. Every unbounded quantity is an outage waiting for the right input.

### Testing

| Suite | Count | Proves |
|---|---|---|
| `WindowingTest` | 11 | Boundaries, `floorDiv` before the epoch, late-arrival grace, dimension-order identity |
| `CardinalityGuardTest` | 12 | Overflow collapses, generated names and long text are bounded, totals survive, per-tenant isolation, bounded under 32-thread abuse |
| `BackpressureTest` | 9 | Shedding is fast and bounded; **every offered event is accounted for** |
| `RollupPersistenceTest` | 10 | UPSERT merge, partition routing, `DEFAULT` fallback, jsonb identity |
| `IngestPipelineEndToEndTest` | 10 | HTTP → buffer → rollup → Postgres → query API |

Techniques worth calling out:

- **Mutable injected clock** — "6 minutes late is dropped" and "1000 seconds idle does not bank
  burst" run in microseconds and never flake. No `Thread.sleep` anywhere in the time-dependent tests.
- **Real Postgres, never H2** — the schema depends on range partitioning, generated columns, `jsonb`
  containment, GIN, and `ON CONFLICT DO UPDATE`. None exist in H2; a test against it would pass while
  the production schema was invalid.
- **Accounting assertions** — `accepted + shed == offered`. An event that is neither has vanished
  silently, and silent loss in a telemetry pipeline is undetectable by definition.
- **`@SpringBootTest(properties = ...)` for overrides, not a test `application.yml`.** A test-classpath
  `application.yml` shadows the production one entirely, and `spring.config.import` does not fix it —
  an imported document takes precedence *over* the importing one, so the overrides silently lost and
  every window stayed open for a full minute. Annotation properties sit near the top of Spring's
  precedence order and are unambiguous.

---

## The trade-off worth explaining in an interview

This service and the order pipeline (App 2 in this portfolio) make **opposite durability choices**:

| | This service | Order pipeline |
|---|---|---|
| Ack means | buffered in memory | committed to Postgres |
| Loss on hard kill | the buffer | nothing |
| Ack latency | sub-millisecond | one DB transaction |
| Mechanism | bounded queue + shed | transactional outbox |
| Because | 0.01% loss is invisible in a report | a lost order is lost revenue |

Same engineer, same stack, opposite answer — because the workloads have opposite requirements.
**Knowing which guarantee a workload actually needs is the decision worth making.**

---

## Project layout

```
src/main/java/com/portfolio/analytics/
├── model/         AnalyticsEvent, WindowKey (canonical dimensions), Aggregate (LongAdder)
├── ingest/        IngestController (202/207/503), IngestPipeline (workers, flush, shutdown drain)
├── buffer/        EventBuffer — bounded queue, load shedding, saturation gauge
├── cardinality/   CardinalityGuard, AnalyticsProperties
├── rollup/        RollupEngine (tumbling windows), RollupWriter (batched idempotent UPSERT)
├── query/         QueryController — timeseries, breakdown, raw rollups
├── metrics/       IngestHealthIndicator (OUT_OF_SERVICE, not DOWN), AdminController
└── config/        injectable Clock, ObjectMapper
docs/ARCHITECTURE.md   failure model, windowing semantics, decision log, known limitations
loadtest/              k6 script + how to report throughput honestly
```

---

## Resume bullet

> Built a real-time analytics ingestion service (Spring Boot 3.5, Java 21 virtual threads, Kafka,
> partitioned Postgres) that pre-aggregates events into event-time tumbling windows on the write
> path, compressing 500 raw events into a single rollup row and turning dashboard queries from
> unbounded scans into indexed range reads. Implemented bounded backpressure with explicit load
> shedding (503 + Retry-After, 207 partial-batch) so overload degrades gracefully instead of ending
> in an OutOfMemoryError, and a cardinality guard that collapses runaway dimension values to
> `__other__` without ever losing an event — verified by tests asserting every offered event is
> either accepted or explicitly shed, and that tracked cardinality stays bounded under 32,000
> distinct values against a limit of 100.

## Interview questions this project prepares you for

- Why is an unbounded queue worse than shedding load? Walk me through the failure sequence.
- What is a cardinality explosion? Why does scaling up not fix it?
- Why collapse to `__other__` instead of dropping the event?
- Event time vs processing time — give me a case where the difference matters.
- Why can a window never be both open for late events and ready to flush?
- Why `floorDiv` instead of `/` when computing window starts?
- Why must dimension keys be canonically ordered?
- Why `LongAdder` instead of `AtomicLong`?
- Where do virtual threads help here, and where do they not?
- Why partition the rollup table? What does `DROP TABLE` buy over `DELETE`?
- Why is the UPSERT a merge rather than an insert or `DO NOTHING`?
- Why does high saturation report `OUT_OF_SERVICE` rather than `DOWN`?
- This service can lose buffered events. Why is that acceptable here but not for orders?
