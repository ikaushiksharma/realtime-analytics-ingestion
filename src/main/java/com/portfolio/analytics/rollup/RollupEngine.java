package com.portfolio.analytics.rollup;

import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.model.Aggregate;
import com.portfolio.analytics.model.AnalyticsEvent;
import com.portfolio.analytics.model.WindowKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Pre-aggregates events into tumbling time windows before they ever reach storage.
 *
 * <p><b>Why pre-aggregate at all.</b> Storing raw events and computing
 * {@code SELECT count(*) ... GROUP BY} at query time is simple and does not scale: a dashboard
 * covering one day at 10k events/sec would scan 864 million rows per panel refresh. Rolling up on
 * the write path collapses those events into one row per (window, dimension combination), turning
 * an unbounded scan into an indexed range read. The compression ratio is typically several orders
 * of magnitude, and it is paid once at write rather than repeatedly at read.
 *
 * <p><b>The trade:</b> pre-aggregation fixes the granularity. Once events are rolled into
 * one-minute buckets, no query can ever ask a per-second question, and a dimension not included in
 * the key cannot be filtered on later. Raw events are therefore still published to Kafka in
 * parallel, so a slower exact-query path remains possible. Rollups serve dashboards; raw events
 * serve forensics.
 *
 * <p><b>Late events.</b> Events are windowed by {@code eventTime}, not arrival time, so a mobile
 * client that buffered while offline still lands in the minute the event actually occurred. Events
 * older than the grace period are counted and dropped rather than silently discarded: a rising
 * {@code analytics.rollup.dropped_late} is a real signal about client health, and losing it would
 * hide a data-quality problem.
 */
@Component
public class RollupEngine {

    private static final Logger log = LoggerFactory.getLogger(RollupEngine.class);

    private final Duration windowSize;
    private final Duration lateGracePeriod;
    private final Clock clock;

    private final Counter aggregatedCounter;
    private final Counter lateDroppedCounter;
    private final Counter lateAcceptedCounter;

    /**
     * Open windows, keyed by (tenant, eventType, windowStart, dimensions).
     *
     * <p>{@link ConcurrentHashMap} with {@link Aggregate} values gives lock-free accumulation:
     * {@code computeIfAbsent} synchronises only on the bin for a new key, and updates to an existing
     * {@code Aggregate} use adders that never block. Under load almost every event takes the
     * contention-free path.
     *
     * <p>Its size is bounded by the cardinality guard, which is why that component is not optional.
     */
    private final ConcurrentHashMap<WindowKey, Aggregate> openWindows = new ConcurrentHashMap<>();

    public RollupEngine(AnalyticsProperties properties, Clock clock, MeterRegistry registry) {
        this.windowSize = properties.getRollup().getWindowSize();
        this.lateGracePeriod = properties.getRollup().getLateGracePeriod();
        this.clock = clock;

        this.aggregatedCounter = Counter.builder("analytics.rollup.aggregated").register(registry);
        this.lateDroppedCounter = Counter.builder("analytics.rollup.dropped_late")
                .description("Events discarded because their window closed beyond the grace period")
                .register(registry);
        this.lateAcceptedCounter = Counter.builder("analytics.rollup.late_accepted")
                .description("Events that arrived after their window closed but within the grace period")
                .register(registry);

        registry.gauge("analytics.rollup.open_windows", openWindows, ConcurrentHashMap::size);
    }

    /**
     * Folds one event into its window.
     *
     * @return true if the event was aggregated, false if it was too late to matter
     */
    public boolean accept(AnalyticsEvent event) {
        Instant now = clock.instant();
        Instant windowStart = WindowKey.floorToWindow(event.eventTime(), windowSize);
        Instant windowEnd = windowStart.plus(windowSize);

        if (windowEnd.plus(lateGracePeriod).isBefore(now)) {
            // Beyond the grace period. Counting the drop is the point: a silent discard would hide
            // a client-side clock or buffering problem that only shows up as missing data later.
            lateDroppedCounter.increment();
            return false;
        }
        if (windowEnd.isBefore(now)) {
            lateAcceptedCounter.increment();
        }

        var key = new WindowKey(event.tenantId(), event.eventType(), windowStart, event.dimensions());
        // Recorded inside compute(), which excludes a concurrent remove(). Looking the aggregate up
        // and recording afterwards could add to one that a flush had already taken and written.
        openWindows.compute(key, (k, aggregate) -> {
            var target = aggregate == null ? new Aggregate() : aggregate;
            target.record(event.value());
            return target;
        });
        aggregatedCounter.increment();
        return true;
    }

    public void acceptAll(Collection<AnalyticsEvent> events) {
        events.forEach(this::accept);
    }

    /**
     * Removes and returns every window that can no longer receive events.
     *
     * <p><b>Removal is atomic per key.</b> Each candidate is taken with {@code remove()}, so a
     * concurrent writer either finds the key (and its update is included in this flush) or does not
     * (and creates a fresh window that the next flush picks up). Reading the value and then removing
     * it as two steps would silently drop any increment landing in between - a small, permanent,
     * and effectively undebuggable undercount.
     *
     * <p>Windows still inside the grace period are deliberately left open, because a late event must
     * be able to join an existing bucket rather than create a duplicate one.
     */
    public List<WindowSnapshot> flushClosedWindows() {
        Instant now = clock.instant();
        Instant cutoff = now.minus(lateGracePeriod);

        var flushed = new java.util.ArrayList<WindowSnapshot>();

        for (WindowKey key : List.copyOf(openWindows.keySet())) {
            Instant windowEnd = key.windowStart().plus(windowSize);
            if (windowEnd.isAfter(cutoff)) {
                continue;   // still open for late arrivals
            }

            Aggregate aggregate = openWindows.remove(key);
            if (aggregate != null) {
                flushed.add(WindowSnapshot.of(key, windowEnd, aggregate));
            }
        }

        if (!flushed.isEmpty()) {
            log.debug("Flushing {} closed windows ({} still open)", flushed.size(), openWindows.size());
        }
        return flushed;
    }

    /**
     * Flushes every window regardless of age.
     *
     * <p>Used on shutdown. Without it, an orderly restart would silently discard every window still
     * inside its grace period - which is to say, all the most recent data.
     */
    public List<WindowSnapshot> flushAll() {
        var flushed = new java.util.ArrayList<WindowSnapshot>();
        for (WindowKey key : List.copyOf(openWindows.keySet())) {
            Aggregate aggregate = openWindows.remove(key);
            if (aggregate != null) {
                flushed.add(WindowSnapshot.of(key, key.windowStart().plus(windowSize), aggregate));
            }
        }
        return flushed;
    }

    /** Puts back windows whose write failed, merging with anything that arrived in the meantime. */
    public void restore(Collection<WindowSnapshot> snapshots) {
        for (WindowSnapshot s : snapshots) {
            var key = new WindowKey(s.tenantId(), s.eventType(), s.windowStart(), s.dimensions());
            openWindows.compute(key, (k, aggregate) -> {
                var target = aggregate == null ? new Aggregate() : aggregate;
                target.merge(s.count(), s.sum(), s.min(), s.max());
                return target;
            });
        }
    }

    public int openWindowCount() {
        return openWindows.size();
    }

    /** An immutable point-in-time copy of one completed bucket, ready to be written. */
    public record WindowSnapshot(
            String tenantId,
            String eventType,
            Instant windowStart,
            Instant windowEnd,
            Map<String, String> dimensions,
            long count,
            double sum,
            double min,
            double max) {

        static WindowSnapshot of(WindowKey key, Instant windowEnd, Aggregate aggregate) {
            return new WindowSnapshot(
                    key.tenantId(),
                    key.eventType(),
                    key.windowStart(),
                    windowEnd,
                    key.dimensions(),
                    aggregate.count(),
                    aggregate.sum(),
                    aggregate.min(),
                    aggregate.max());
        }
    }
}
