package com.portfolio.analytics.model;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

/**
 * Identity of one aggregation bucket: a time window plus the dimension combination.
 *
 * <p>Two details make this correct rather than merely plausible:
 *
 * <ol>
 *   <li><b>Dimensions are stored in a {@link TreeMap}.</b> {@code {a=1,b=2}} and {@code {b=2,a=1}}
 *       are the same group and must hash identically. With an insertion-ordered map they would
 *       land in different buckets and one logical group would be split in two — a silent
 *       under-count that is very hard to spot.
 *   <li><b>The window start is floored to the window size</b>, so buckets tile the timeline exactly
 *       with no gaps and no overlap.
 * </ol>
 *
 * <p>Being a record, this gets structural {@code equals}/{@code hashCode} — exactly what a
 * {@link java.util.concurrent.ConcurrentHashMap} key needs.
 */
public record WindowKey(
        String tenantId,
        String eventType,
        Instant windowStart,
        Map<String, String> dimensions) {

    public WindowKey {
        // TreeMap: canonical ordering makes equality independent of insertion order.
        dimensions = java.util.Collections.unmodifiableSortedMap(new TreeMap<>(dimensions));
    }

    /**
     * Floors an instant to the start of its tumbling window.
     *
     * <p>Integer division on epoch millis. For a 60s window, 10:00:37.412 → 10:00:00.000. Every
     * instant maps to exactly one window, which is what makes the windows tumbling (non-overlapping
     * and gapless) rather than sliding.
     */
    public static Instant floorToWindow(Instant instant, Duration windowSize) {
        long windowMillis = windowSize.toMillis();
        long epochMillis = instant.toEpochMilli();
        return Instant.ofEpochMilli(Math.floorDiv(epochMillis, windowMillis) * windowMillis);
    }

    public static WindowKey of(AnalyticsEvent event, Duration windowSize) {
        return new WindowKey(
                event.tenantId(),
                event.eventType(),
                floorToWindow(event.eventTime(), windowSize),
                event.dimensions());
    }
}
