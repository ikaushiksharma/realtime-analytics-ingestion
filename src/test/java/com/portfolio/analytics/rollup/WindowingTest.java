package com.portfolio.analytics.rollup;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.model.AnalyticsEvent;
import com.portfolio.analytics.model.WindowKey;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Windowing correctness — pure unit tests against an injectable clock.
 *
 * <p>Every assertion here concerns time, and none of them sleeps. Testing "an event 6 minutes late
 * is dropped" by actually waiting 6 minutes would be both unbearably slow and flaky; advancing a
 * mutable clock makes it instant and exact.
 */
class WindowingTest {

    private MutableClock clock;
    private RollupEngine engine;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.parse("2026-03-01T10:00:00Z"));
        var props = new AnalyticsProperties();
        props.getRollup().setWindowSize(Duration.ofMinutes(1));
        props.getRollup().setLateGracePeriod(Duration.ofMinutes(5));
        engine = new RollupEngine(props, clock, new SimpleMeterRegistry());
    }

    private static AnalyticsEvent event(Instant eventTime, Map<String, String> dims, double value) {
        return new AnalyticsEvent("tenant-1", "impression", eventTime, eventTime, dims, value);
    }

    // ---------- window boundaries ----------

    @Test
    @DisplayName("instants floor to the start of their window, so windows tile the timeline exactly")
    void flooringIsExact() {
        var window = Duration.ofMinutes(1);

        assertThat(WindowKey.floorToWindow(Instant.parse("2026-03-01T10:00:00Z"), window))
                .isEqualTo(Instant.parse("2026-03-01T10:00:00Z"));
        assertThat(WindowKey.floorToWindow(Instant.parse("2026-03-01T10:00:37.412Z"), window))
                .isEqualTo(Instant.parse("2026-03-01T10:00:00Z"));
        assertThat(WindowKey.floorToWindow(Instant.parse("2026-03-01T10:00:59.999Z"), window))
                .as("the last millisecond still belongs to the same window")
                .isEqualTo(Instant.parse("2026-03-01T10:00:00Z"));
        assertThat(WindowKey.floorToWindow(Instant.parse("2026-03-01T10:01:00.000Z"), window))
                .as("and the next millisecond starts the next one — no gap, no overlap")
                .isEqualTo(Instant.parse("2026-03-01T10:01:00Z"));
    }

    @Test
    @DisplayName("flooring works for instants before the epoch (floorDiv, not integer division)")
    void flooringHandlesNegativeEpoch() {
        // Plain integer division truncates TOWARD ZERO, so a pre-epoch instant would floor to the
        // window AFTER the one it belongs to. Math.floorDiv rounds toward negative infinity.
        var result = WindowKey.floorToWindow(Instant.parse("1969-12-31T23:59:30Z"), Duration.ofMinutes(1));
        assertThat(result).isEqualTo(Instant.parse("1969-12-31T23:59:00Z"));
    }

    @Test
    @DisplayName("events in the same minute share one bucket; the next minute gets its own")
    void eventsGroupIntoTumblingWindows() {
        engine.accept(event(Instant.parse("2026-03-01T10:00:05Z"), Map.of("country", "US"), 1));
        engine.accept(event(Instant.parse("2026-03-01T10:00:55Z"), Map.of("country", "US"), 1));
        engine.accept(event(Instant.parse("2026-03-01T10:01:05Z"), Map.of("country", "US"), 1));

        assertThat(engine.openWindowCount())
                .as("two distinct minutes, therefore two buckets")
                .isEqualTo(2);
    }

    // ---------- dimension identity ----------

    @Test
    @DisplayName("dimension ORDER must not affect bucket identity")
    void dimensionOrderDoesNotSplitBuckets() {
        // The bug this guards against is a silent undercount: with an insertion-ordered map,
        // {a,b} and {b,a} hash differently and one logical group is split in two.
        var forward = new java.util.LinkedHashMap<String, String>();
        forward.put("country", "US");
        forward.put("device", "mobile");

        var reversed = new java.util.LinkedHashMap<String, String>();
        reversed.put("device", "mobile");
        reversed.put("country", "US");

        engine.accept(event(Instant.parse("2026-03-01T10:00:05Z"), forward, 1));
        engine.accept(event(Instant.parse("2026-03-01T10:00:06Z"), reversed, 1));

        assertThat(engine.openWindowCount())
                .as("same dimensions in a different order is the SAME group")
                .isEqualTo(1);
    }

    @Test
    @DisplayName("different dimension values produce different buckets")
    void differentDimensionsAreSeparateBuckets() {
        engine.accept(event(Instant.parse("2026-03-01T10:00:05Z"), Map.of("country", "US"), 1));
        engine.accept(event(Instant.parse("2026-03-01T10:00:05Z"), Map.of("country", "UK"), 1));

        assertThat(engine.openWindowCount()).isEqualTo(2);
    }

    // ---------- late events ----------

    @Test
    @DisplayName("an event inside the grace period joins its ORIGINAL window, not the current one")
    void lateEventJoinsItsOwnWindow() {
        engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1));

        // Three minutes pass; a straggler for the 10:00 window arrives.
        clock.advance(Duration.ofMinutes(3));
        engine.accept(event(Instant.parse("2026-03-01T10:00:45Z"), Map.of(), 1));

        assertThat(engine.openWindowCount())
                .as("windowing by eventTime means the late event lands in 10:00, not 10:03")
                .isEqualTo(1);

        clock.advance(Duration.ofMinutes(10));
        var flushed = engine.flushClosedWindows();
        assertThat(flushed).hasSize(1);
        assertThat(flushed.getFirst().count())
                .as("both events counted in the same bucket")
                .isEqualTo(2);
    }

    @Test
    @DisplayName("an event beyond the grace period is dropped rather than corrupting a closed window")
    void tooLateIsDropped() {
        clock.advance(Duration.ofMinutes(30));

        boolean accepted = engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1));

        assertThat(accepted)
                .as("the 10:00 window closed at 10:06; accepting now would silently revise history")
                .isFalse();
        assertThat(engine.openWindowCount()).isZero();
    }

    @Test
    @DisplayName("the grace boundary is exact, not approximate")
    void gracePeriodBoundaryIsPrecise() {
        // Window 10:00-10:01, grace 5m, so it stays open until 10:06:00.
        clock.setTo(Instant.parse("2026-03-01T10:05:59Z"));
        assertThat(engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1)))
                .as("one second before the deadline: accepted")
                .isTrue();

        clock.setTo(Instant.parse("2026-03-01T10:06:01Z"));
        assertThat(engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1)))
                .as("one second after: dropped")
                .isFalse();
    }

    // ---------- flushing ----------

    @Test
    @DisplayName("flush only emits windows past their grace period — open ones stay put")
    void flushRespectsGracePeriod() {
        engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1));

        clock.advance(Duration.ofMinutes(2));
        assertThat(engine.flushClosedWindows())
                .as("still inside the grace period, so a late event could still arrive")
                .isEmpty();
        assertThat(engine.openWindowCount()).isEqualTo(1);

        clock.advance(Duration.ofMinutes(10));
        assertThat(engine.flushClosedWindows()).hasSize(1);
        assertThat(engine.openWindowCount())
                .as("a flushed window is removed, never flushed twice")
                .isZero();
    }

    @Test
    @DisplayName("aggregates carry count, sum, min and max")
    void aggregatesComputeStatistics() {
        Instant t = Instant.parse("2026-03-01T10:00:10Z");
        engine.accept(event(t, Map.of("c", "US"), 10.0));
        engine.accept(event(t, Map.of("c", "US"), 30.0));
        engine.accept(event(t, Map.of("c", "US"), 20.0));

        clock.advance(Duration.ofMinutes(10));
        var snapshot = engine.flushClosedWindows().getFirst();

        assertThat(snapshot.count()).isEqualTo(3);
        assertThat(snapshot.sum()).isEqualTo(60.0);
        assertThat(snapshot.min()).isEqualTo(10.0);
        assertThat(snapshot.max()).isEqualTo(30.0);
    }

    @Test
    @DisplayName("flushAll drains everything, so a shutdown does not discard recent data")
    void flushAllIgnoresGracePeriod() {
        engine.accept(event(Instant.parse("2026-03-01T10:00:30Z"), Map.of(), 1));
        engine.accept(event(Instant.parse("2026-03-01T10:00:31Z"), Map.of("x", "y"), 1));

        // Nothing is past its grace period, so the normal flush would emit nothing and a restart
        // would silently lose the most recent windows.
        assertThat(engine.flushClosedWindows()).isEmpty();

        assertThat(engine.flushAll()).hasSize(2);
        assertThat(engine.openWindowCount()).isZero();
    }

    /** A {@link Clock} tests can move at will. */
    static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant start) {
            this.now = start;
        }

        void advance(Duration d) {
            now = now.plus(d);
        }

        void setTo(Instant instant) {
            now = instant;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
