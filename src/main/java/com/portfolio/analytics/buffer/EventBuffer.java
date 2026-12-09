package com.portfolio.analytics.buffer;

import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.model.AnalyticsEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/**
 * Bounded staging area between the HTTP threads and the Kafka publisher.
 *
 * <p><b>Why bounded.</b> The obvious implementation uses an unbounded {@code LinkedBlockingQueue} so
 * ingest "never blocks". That does not remove backpressure - it defers it. When consumers cannot
 * keep up, the queue grows, heap fills, GC pauses lengthen, latency collapses, and eventually the
 * process dies with an {@code OutOfMemoryError}, taking every in-flight event with it. The system
 * fails at the worst possible moment, in the worst possible way, having already served minutes of
 * unacceptable latency.
 *
 * <p>A bounded queue converts that into an explicit, immediate, and recoverable decision: when the
 * buffer is full we <b>shed load</b> and tell the client so with a 503 and a {@code Retry-After}.
 * Shedding 5% of traffic for thirty seconds is vastly better than losing 100% of it for five
 * minutes. Choosing where that limit sits is the engineering; pretending there is no limit is not.
 *
 * <p><b>Why {@link ArrayBlockingQueue}.</b> It allocates its backing array once at construction, so
 * the queue's memory cost is fixed and known at startup rather than growing per element the way a
 * linked queue does. That predictability is the point of the component.
 *
 * <p><b>Drain semantics.</b> {@link #drainBatch()} blocks briefly for the first event and then takes
 * whatever else is immediately available, up to the batch size. This adapts automatically: under
 * heavy load it returns full batches (maximum throughput), and under light load it returns small
 * batches quickly (low latency). A fixed "wait until N events" policy would strand a quiet tenant's
 * events indefinitely.
 */
@Component
public class EventBuffer {

    private final BlockingQueue<AnalyticsEvent> queue;
    private final int batchSize;
    private final long offerTimeoutMillis;
    private final Duration maxBatchDelay;

    private final Counter acceptedCounter;
    private final Counter shedCounter;

    public EventBuffer(AnalyticsProperties properties, MeterRegistry registry) {
        var ingest = properties.getIngest();
        this.queue = new ArrayBlockingQueue<>(ingest.getQueueCapacity());
        this.batchSize = ingest.getBatchSize();
        this.offerTimeoutMillis = ingest.getOfferTimeout().toMillis();
        this.maxBatchDelay = ingest.getMaxBatchDelay();

        this.acceptedCounter = Counter.builder("analytics.events.accepted").register(registry);
        this.shedCounter = Counter.builder("analytics.events.shed")
                .description("Events rejected because the ingest buffer was full")
                .register(registry);

        // Queue depth is THE leading indicator of ingest health. It rises before latency does, so
        // an alert on this fires while there is still time to react.
        registry.gauge("analytics.buffer.depth", queue, BlockingQueue::size);
        registry.gauge("analytics.buffer.capacity", ingest.getQueueCapacity());
    }

    /**
     * Offers an event to the buffer.
     *
     * <p>Waits up to {@code offerTimeout} for space rather than failing instantly. That short wait
     * absorbs ordinary jitter - a brief consumer stall should not cause visible rejections - while
     * the bounded wait guarantees an HTTP thread can never be parked indefinitely by a stuck
     * consumer. Blocking forever here would let one slow downstream exhaust the whole servlet pool.
     *
     * @return true if buffered, false if the event was shed
     */
    public boolean offer(AnalyticsEvent event) {
        try {
            boolean accepted = queue.offer(event, offerTimeoutMillis, TimeUnit.MILLISECONDS);
            if (accepted) {
                acceptedCounter.increment();
            } else {
                shedCounter.increment();
            }
            return accepted;
        } catch (InterruptedException e) {
            // Restore the flag. Swallowing an interrupt leaves the thread unable to be shut down
            // cleanly, which turns a graceful shutdown into a hang.
            Thread.currentThread().interrupt();
            shedCounter.increment();
            return false;
        }
    }

    /**
     * Takes the next batch, blocking up to {@code maxBatchDelay} for the first event.
     *
     * @return a non-empty batch, or an empty list if nothing arrived within the delay
     */
    public List<AnalyticsEvent> drainBatch() throws InterruptedException {
        AnalyticsEvent first = queue.poll(maxBatchDelay.toMillis(), TimeUnit.MILLISECONDS);
        if (first == null) {
            return List.of();
        }

        var batch = new ArrayList<AnalyticsEvent>(batchSize);
        batch.add(first);
        // drainTo does NOT block: it takes only what is already queued. Under load that fills the
        // batch immediately; when idle it adds nothing and we return the single event without delay.
        queue.drainTo(batch, batchSize - 1);
        return batch;
    }

    public int depth() {
        return queue.size();
    }

    public int remainingCapacity() {
        return queue.remainingCapacity();
    }

    /**
     * Fraction of capacity in use, 0.0 to 1.0.
     *
     * <p>Exposed so the health endpoint can report DEGRADED before the buffer is actually full,
     * giving a load balancer the chance to shift traffic away while shedding is still avoidable.
     */
    public double saturation() {
        int capacity = queue.size() + queue.remainingCapacity();
        return capacity == 0 ? 0.0 : (double) queue.size() / capacity;
    }
}
