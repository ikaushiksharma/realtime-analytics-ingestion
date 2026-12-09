package com.portfolio.analytics.model;

import java.time.Instant;
import java.util.Map;

/**
 * A single tracked event.
 *
 * <p>Two timestamps, and the distinction is the foundation of every windowing decision in this
 * service:
 *
 * <ul>
 *   <li><b>{@code eventTime}</b> — when the thing actually happened, as reported by the client.
 *       Aggregation windows are keyed on this, so a rollup means "impressions that occurred between
 *       10:00 and 10:01" regardless of when they arrived.
 *   <li><b>{@code ingestTime}</b> — when we received it. Set server-side and never trusted from the
 *       client. Used to measure ingest lag and to detect clients with broken clocks.
 * </ul>
 *
 * <p>Aggregating by arrival time instead would be simpler and wrong: a mobile client that buffers
 * events offline for an hour would dump them all into the current minute, producing a phantom spike
 * and leaving the real minute empty.
 *
 * @param dimensions low-cardinality attributes to group by (country, campaign, device...)
 * @param value      the measurement — 1 for a count, or a revenue/duration figure
 */
public record AnalyticsEvent(
        String tenantId,
        String eventType,
        Instant eventTime,
        Instant ingestTime,
        Map<String, String> dimensions,
        double value) {

    public AnalyticsEvent {
        dimensions = dimensions == null ? Map.of() : Map.copyOf(dimensions);
    }
}
