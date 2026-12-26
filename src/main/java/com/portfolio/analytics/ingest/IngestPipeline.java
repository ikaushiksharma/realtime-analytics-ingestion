package com.portfolio.analytics.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.analytics.buffer.EventBuffer;
import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.model.AnalyticsEvent;
import com.portfolio.analytics.rollup.RollupEngine;
import com.portfolio.analytics.rollup.RollupWriter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The consumer side of the buffer: drains batches, folds them into rollups, and forwards the raw
 * events to Kafka.
 *
 * <p><b>Why a dedicated thread pool rather than the HTTP threads.</b> Keeping the drain off the
 * request path is the entire reason ingest latency is decoupled from Kafka's. If publishing
 * happened inline, a broker hiccup would immediately become client-visible latency and then a
 * servlet thread-pool exhaustion.
 *
 * <p><b>Platform threads, not virtual threads, for these workers.</b> Virtual threads shine when
 * threads are numerous and mostly blocked; here there are a handful of long-lived workers doing
 * CPU-bound aggregation punctuated by batched I/O, which is exactly the shape platform threads are
 * already good at. Virtual threads are enabled for the *servlet* layer instead (see
 * {@code application.yml}), where thousands of concurrent short-lived blocking requests is precisely
 * their sweet spot. Using the right one in each place is the point; using them everywhere is cargo
 * cult.
 */
@Component
public class IngestPipeline {

    private static final Logger log = LoggerFactory.getLogger(IngestPipeline.class);

    private final EventBuffer buffer;
    private final RollupEngine rollupEngine;
    private final RollupWriter rollupWriter;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String rawTopic;
    private final int workerCount;
    private final boolean publishRawEvents;

    private final Counter publishedCounter;
    private final Counter publishFailureCounter;
    private final Counter rejectedWindowCounter;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService workers;

    public IngestPipeline(EventBuffer buffer,
                          RollupEngine rollupEngine,
                          RollupWriter rollupWriter,
                          KafkaTemplate<String, String> kafkaTemplate,
                          ObjectMapper objectMapper,
                          AnalyticsProperties properties,
                          MeterRegistry registry,
                          @Value("${analytics.pipeline.workers:4}") int workerCount,
                          @Value("${analytics.pipeline.raw-topic:analytics.events.raw}") String rawTopic,
                          @Value("${analytics.pipeline.publish-raw:true}") boolean publishRawEvents) {
        this.buffer = buffer;
        this.rollupEngine = rollupEngine;
        this.rollupWriter = rollupWriter;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.workerCount = workerCount;
        this.rawTopic = rawTopic;
        this.publishRawEvents = publishRawEvents;

        this.publishedCounter = Counter.builder("analytics.kafka.published").register(registry);
        this.publishFailureCounter = Counter.builder("analytics.kafka.publish_failures").register(registry);
        this.rejectedWindowCounter = Counter.builder("analytics.rollup.rejected_windows").register(registry);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        workers = Executors.newFixedThreadPool(workerCount, r -> {
            Thread t = new Thread(r);
            t.setName("ingest-worker-" + t.threadId());
            // Daemon so a stuck worker can never prevent JVM shutdown.
            t.setDaemon(true);
            return t;
        });
        for (int i = 0; i < workerCount; i++) {
            workers.submit(this::drainLoop);
        }
        log.info("Ingest pipeline started with {} workers", workerCount);
    }

    private void drainLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                List<AnalyticsEvent> batch = buffer.drainBatch();
                if (batch.isEmpty()) {
                    continue;   // drainBatch already waited; looping immediately is not a busy spin
                }
                process(batch);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // A worker that dies silently reduces throughput with no visible cause. Log and
                // keep going: one bad batch must not permanently remove a worker.
                log.error("Ingest worker failed to process a batch", e);
            }
        }
    }

    private void process(List<AnalyticsEvent> batch) {
        // Rollup FIRST. It is in-memory and cannot fail on a broker outage, so the aggregates that
        // serve dashboards stay correct even when Kafka is unavailable.
        rollupEngine.acceptAll(batch);

        if (publishRawEvents) {
            publishRaw(batch);
        }
    }

    private void publishRaw(List<AnalyticsEvent> batch) {
        for (AnalyticsEvent event : batch) {
            try {
                String payload = objectMapper.writeValueAsString(event);
                // Fire-and-forget with an async callback. Blocking on each send would serialise the
                // batch and destroy throughput; the producer's own internal batching makes this
                // efficient. Raw events are a secondary, best-effort stream - the rollups are the
                // primary product and they have already been recorded above.
                kafkaTemplate.send(rawTopic, event.tenantId(), payload)
                        .whenComplete((result, error) -> {
                            if (error != null) {
                                publishFailureCounter.increment();
                            } else {
                                publishedCounter.increment();
                            }
                        });
            } catch (Exception e) {
                publishFailureCounter.increment();
                log.debug("Could not publish raw event: {}", e.getMessage());
            }
        }
    }

    /** Periodically persists windows that can no longer receive events. */
    @Scheduled(fixedDelayString = "${analytics.rollup.flush-interval:10s}")
    public void flushRollups() {
        try {
            persist(rollupEngine.flushClosedWindows());
        } catch (Exception e) {
            log.error("Rollup flush failed", e);
        }
    }

    /**
     * Writes windows that have already left memory, so a failure here must not lose them.
     *
     * <p>If the database is unavailable they go back into the engine and the next flush retries. If
     * it rejects the data itself, retrying would fail forever and hold every tenant's rows hostage,
     * so the batch is halved until only the offending row is dropped.
     */
    private void persist(List<RollupEngine.WindowSnapshot> windows) {
        if (windows.isEmpty()) {
            return;
        }
        try {
            rollupWriter.write(windows);
        } catch (DataIntegrityViolationException e) {
            if (windows.size() == 1) {
                rejectedWindowCounter.increment();
                log.error("Dropping a window the database will not accept: {}", windows.getFirst(), e);
                return;
            }
            int middle = windows.size() / 2;
            persist(windows.subList(0, middle));
            persist(windows.subList(middle, windows.size()));
        } catch (RuntimeException e) {
            rollupEngine.restore(windows);
            log.error("Could not write {} windows; keeping them for the next flush", windows.size(), e);
        }
    }

    /**
     * Drains everything on shutdown.
     *
     * <p>Without this, a rolling deploy discards every window still inside its grace period - which
     * is precisely the most recent data, and the loss would appear as an unexplained dip in the
     * dashboard at every deployment.
     */
    @PreDestroy
    public void shutdown() {
        log.info("Shutting down ingest pipeline");
        running.set(false);

        if (workers != null) {
            workers.shutdown();
            try {
                if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
                    workers.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                workers.shutdownNow();
            }
        }

        try {
            // Drain whatever is still buffered, then flush every open window.
            List<AnalyticsEvent> remaining;
            while (!(remaining = buffer.drainBatch()).isEmpty()) {
                rollupEngine.acceptAll(remaining);
            }
            var all = rollupEngine.flushAll();
            persist(all);
            log.info("Flushed {} windows on shutdown, {} could not be written",
                    all.size(), rollupEngine.openWindowCount());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("Failed to flush windows during shutdown", e);
        }
    }
}
