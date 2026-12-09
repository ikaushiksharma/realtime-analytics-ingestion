package com.portfolio.analytics.buffer;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.model.AnalyticsEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Backpressure and load-shedding behaviour.
 *
 * <p>These tests describe what the service does when it is <em>losing</em> — which is the behaviour
 * nobody specifies and everybody discovers during an incident. The guarantee being asserted is:
 * under overload the service sheds a bounded amount of load quickly and stays alive, rather than
 * accepting everything and dying later.
 */
class BackpressureTest {

    private static EventBuffer buffer(int capacity, Duration offerTimeout) {
        var props = new AnalyticsProperties();
        props.getIngest().setQueueCapacity(capacity);
        props.getIngest().setBatchSize(100);
        props.getIngest().setOfferTimeout(offerTimeout);
        props.getIngest().setMaxBatchDelay(Duration.ofMillis(50));
        return new EventBuffer(props, new SimpleMeterRegistry());
    }

    private static AnalyticsEvent event() {
        Instant now = Instant.now();
        return new AnalyticsEvent("t1", "impression", now, now, Map.of(), 1.0);
    }

    @Test
    @DisplayName("events are accepted while capacity remains")
    void acceptsUpToCapacity() {
        var buffer = buffer(10, Duration.ofMillis(1));

        for (int i = 0; i < 10; i++) {
            assertThat(buffer.offer(event())).as("event %d", i).isTrue();
        }
        assertThat(buffer.depth()).isEqualTo(10);
        assertThat(buffer.remainingCapacity()).isZero();
    }

    @Test
    @DisplayName("a full buffer SHEDS rather than growing — memory stays bounded under overload")
    void shedsWhenFull() {
        var buffer = buffer(10, Duration.ofMillis(1));
        for (int i = 0; i < 10; i++) {
            buffer.offer(event());
        }

        assertThat(buffer.offer(event()))
                .as("an unbounded queue would accept this and pay for it with an OOM later")
                .isFalse();
        assertThat(buffer.depth())
                .as("the queue must NOT have grown past its declared capacity")
                .isEqualTo(10);
    }

    @Test
    @DisplayName("shedding is FAST — a rejection must not cost more than the offer timeout")
    void sheddingIsBounded() {
        var buffer = buffer(1, Duration.ofMillis(50));
        buffer.offer(event());

        long started = System.nanoTime();
        boolean accepted = buffer.offer(event());
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000;

        assertThat(accepted).isFalse();
        // A slow rejection is nearly as damaging as no rejection: the caller's thread is held, and
        // under load that exhausts the servlet pool. The bounded wait is the whole point.
        assertThat(elapsedMillis)
                .as("rejection must be bounded by the offer timeout, not open-ended")
                .isLessThan(500);
    }

    @Test
    @DisplayName("saturation rises before the buffer is full, enabling early warning")
    void saturationTracksFillLevel() {
        var buffer = buffer(100, Duration.ofMillis(1));
        assertThat(buffer.saturation()).isZero();

        for (int i = 0; i < 80; i++) {
            buffer.offer(event());
        }

        assertThat(buffer.saturation())
                .as("health can report DEGRADED at 0.8 while shedding is still avoidable")
                .isEqualTo(0.8);
    }

    @Test
    @DisplayName("capacity is reclaimed as batches drain, so shedding is transient not permanent")
    void capacityRecoversAfterDraining() throws Exception {
        var buffer = buffer(10, Duration.ofMillis(1));
        for (int i = 0; i < 10; i++) {
            buffer.offer(event());
        }
        assertThat(buffer.offer(event())).isFalse();

        var batch = buffer.drainBatch();

        assertThat(batch).hasSize(10);
        assertThat(buffer.offer(event()))
                .as("once the consumer catches up, ingest resumes automatically")
                .isTrue();
    }

    @Test
    @DisplayName("drainBatch returns quickly with a partial batch instead of stranding events")
    void drainReturnsPartialBatches() throws Exception {
        var buffer = buffer(1000, Duration.ofMillis(1));
        buffer.offer(event());
        buffer.offer(event());

        var batch = buffer.drainBatch();

        assertThat(batch)
                .as("a quiet tenant's 2 events must not wait for a full batch of 100")
                .hasSize(2);
    }

    @Test
    @DisplayName("drainBatch returns empty rather than blocking forever on an idle buffer")
    void drainTimesOutWhenIdle() throws Exception {
        var buffer = buffer(10, Duration.ofMillis(1));

        long started = System.nanoTime();
        var batch = buffer.drainBatch();
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000;

        assertThat(batch).isEmpty();
        assertThat(elapsedMillis)
                .as("a worker must stay responsive to shutdown even with no traffic")
                .isLessThan(1000);
    }

    @Test
    @DisplayName("under concurrent overload, accepted + shed accounts for EVERY event")
    void noEventIsSilentlyLost() throws Exception {
        // The critical property: an event is either buffered or explicitly rejected. An event that
        // is neither has vanished silently, and silent loss in a telemetry pipeline is undetectable
        // by definition — the data simply is not there and nothing says so.
        var buffer = buffer(500, Duration.ofMillis(5));

        int threads = 16;
        int perThread = 500;
        var accepted = new AtomicInteger();
        var shed = new AtomicInteger();
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    try {
                        startGate.await();
                        for (int i = 0; i < perThread; i++) {
                            if (buffer.offer(event())) {
                                accepted.incrementAndGet();
                            } else {
                                shed.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(120, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(accepted.get() + shed.get())
                .as("every one of the %d offered events was either accepted or explicitly shed",
                        threads * perThread)
                .isEqualTo(threads * perThread);
        assertThat(buffer.depth())
                .as("the buffer never exceeded its bound, no matter how hard it was pushed")
                .isLessThanOrEqualTo(500);
        assertThat(shed.get()).as("overload genuinely occurred, so this test proved something")
                .isPositive();
    }

    @Test
    @DisplayName("concurrent producers and consumers lose nothing")
    void producerConsumerIsLossless() throws Exception {
        var buffer = buffer(200, Duration.ofMillis(20));
        int producers = 4;
        int perProducer = 2000;

        var produced = new AtomicInteger();
        var consumed = new AtomicInteger();
        var shedCount = new AtomicInteger();
        var done = new java.util.concurrent.atomic.AtomicBoolean(false);
        var finished = new CountDownLatch(producers);

        try (ExecutorService pool = Executors.newFixedThreadPool(producers + 2)) {
            for (int c = 0; c < 2; c++) {
                pool.submit(() -> {
                    while (!done.get() || buffer.depth() > 0) {
                        try {
                            consumed.addAndGet(buffer.drainBatch().size());
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                });
            }

            for (int p = 0; p < producers; p++) {
                pool.submit(() -> {
                    try {
                        for (int i = 0; i < perProducer; i++) {
                            if (buffer.offer(event())) {
                                produced.incrementAndGet();
                            } else {
                                shedCount.incrementAndGet();
                            }
                        }
                    } finally {
                        finished.countDown();
                    }
                });
            }

            assertThat(finished.await(120, TimeUnit.SECONDS)).isTrue();
            done.set(true);
            Thread.sleep(500);   // let the consumers drain the tail
        }

        assertThat(consumed.get())
                .as("every accepted event reached a consumer — nothing evaporated in the queue")
                .isEqualTo(produced.get());
    }
}
