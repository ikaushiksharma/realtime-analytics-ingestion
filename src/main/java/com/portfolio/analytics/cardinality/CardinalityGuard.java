package com.portfolio.analytics.cardinality;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Bounds the number of distinct values each dimension may take.
 *
 * <p><b>Why this exists.</b> Aggregation cost is proportional to the number of distinct dimension
 * <em>combinations</em>, and that number multiplies:
 *
 * <pre>
 *   country(200) x device(5) x campaign(1000)   =    1,000,000 buckets   - fine
 *   ... x user_id(10,000,000)                   = 10^13 buckets          - the service dies
 * </pre>
 *
 * <p>A single client bug - putting a request id, a session id, or a URL with a cache-buster into a
 * dimension - turns every event into its own bucket. The in-memory aggregation map then grows
 * without bound, the flush writes one row per event, and the service runs out of memory. This is
 * the most common way an analytics pipeline falls over, and it is always caused by data shape,
 * never by traffic volume.
 *
 * <p><b>The policy: replace, never reject.</b> Values beyond the limit are rewritten to
 * {@code __other__} rather than dropped. Dropping the event would lose a real measurement in order
 * to protect a grouping detail; collapsing the dimension keeps every total correct and merely makes
 * that one breakdown less granular. An impression count must never fall because someone added a bad
 * dimension.
 *
 * <p>Tracking is per (tenant, dimension), so one tenant's mistake cannot consume another's budget.
 */
@Component
public class CardinalityGuard {

    private static final Logger log = LoggerFactory.getLogger(CardinalityGuard.class);

    /** Sentinel that replaces any value beyond the limit. */
    public static final String OVERFLOW_VALUE = "__other__";

    private final int maxValuesPerDimension;
    private final int maxDimensionsPerEvent;
    private final Counter collapsedCounter;

    /**
     * Distinct values seen, per (tenant, dimension).
     *
     * <p>Bounded by construction: once a dimension's set reaches the limit it stops growing, so the
     * guard can never become the memory leak it exists to prevent.
     */
    private final ConcurrentHashMap<String, Set<String>> seenValues = new ConcurrentHashMap<>();

    public CardinalityGuard(AnalyticsProperties properties, MeterRegistry registry) {
        this.maxValuesPerDimension = properties.getCardinality().getMaxValuesPerDimension();
        this.maxDimensionsPerEvent = properties.getCardinality().getMaxDimensionsPerEvent();
        this.collapsedCounter = Counter.builder("analytics.cardinality.collapsed")
                .description("Dimension values rewritten to __other__ after exceeding the limit")
                .register(registry);
        registry.gauge("analytics.cardinality.tracked_dimensions", seenValues, ConcurrentHashMap::size);
    }

    /**
     * Returns a sanitised copy of the dimensions.
     *
     * @return dimensions with over-limit values collapsed and excess dimensions dropped
     */
    public Map<String, String> sanitise(String tenantId, Map<String, String> dimensions) {
        if (dimensions == null || dimensions.isEmpty()) {
            return Map.of();
        }

        var result = new LinkedHashMap<String, String>();
        int kept = 0;

        for (var entry : dimensions.entrySet()) {
            if (kept >= maxDimensionsPerEvent) {
                // Bound the WIDTH as well as the depth. An event carrying 500 distinct dimension
                // NAMES is as damaging as one carrying 500 distinct values.
                log.debug("Dropping dimension {} for tenant {}: per-event limit of {} reached",
                        entry.getKey(), tenantId, maxDimensionsPerEvent);
                continue;
            }

            String key = entry.getKey();
            String value = entry.getValue() == null ? "" : entry.getValue();
            result.put(key, admit(tenantId, key, value));
            kept++;
        }

        return result;
    }

    private String admit(String tenantId, String dimension, String value) {
        String trackingKey = trackingKey(tenantId, dimension);
        Set<String> values = seenValues.computeIfAbsent(trackingKey, k -> ConcurrentHashMap.newKeySet());

        // Already known: cheap path, no mutation.
        if (values.contains(value)) {
            return value;
        }

        // Budget exhausted - collapse rather than grow.
        if (values.size() >= maxValuesPerDimension) {
            collapsedCounter.increment();
            return OVERFLOW_VALUE;
        }

        // A benign race is possible here: several threads can pass the size check simultaneously and
        // push the set slightly over the limit. That is deliberate. Locking this path would
        // serialise every event in the service to save a handful of entries, and the guard's job is
        // to bound growth at the order-of-magnitude level, not to enforce an exact count.
        values.add(value);
        if (values.size() == maxValuesPerDimension) {
            log.warn("Tenant {} dimension '{}' hit the cardinality limit of {}; further values will "
                            + "be collapsed to {}",
                    tenantId, dimension, maxValuesPerDimension, OVERFLOW_VALUE);
        }
        return value;
    }

    private static String trackingKey(String tenantId, String dimension) {
        return tenantId + "::" + dimension;
    }

    /** Distinct values currently tracked for a dimension. Used by the admin endpoint and tests. */
    public int trackedValues(String tenantId, String dimension) {
        Set<String> values = seenValues.get(trackingKey(tenantId, dimension));
        return values == null ? 0 : values.size();
    }

    /**
     * Clears tracking state.
     *
     * <p>Called on a schedule so a dimension that was legitimately high-cardinality yesterday (a
     * campaign burst, say) is not penalised forever. Without a reset the guard's decisions would be
     * based on all history rather than on current behaviour.
     */
    public void reset() {
        seenValues.clear();
        log.info("Cardinality tracking reset");
    }
}
