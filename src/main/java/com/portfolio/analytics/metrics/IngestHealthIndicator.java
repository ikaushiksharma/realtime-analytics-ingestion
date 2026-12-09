package com.portfolio.analytics.metrics;

import com.portfolio.analytics.buffer.EventBuffer;
import com.portfolio.analytics.rollup.RollupEngine;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * Reports ingest saturation as a health signal.
 *
 * <p>The important nuance: high saturation reports {@code OUT_OF_SERVICE}, not {@code DOWN}. If the
 * liveness probe went DOWN under load, the orchestrator would kill the pod — destroying its buffered
 * events and shifting its traffic onto the remaining pods, which are already struggling. That is a
 * cascading failure caused by the health check itself.
 *
 * <p>{@code OUT_OF_SERVICE} lets a readiness probe pull the instance out of the load balancer
 * temporarily while it drains, then return it. Distinguishing "temporarily overloaded" from "broken"
 * is the difference between shedding load gracefully and taking the fleet down.
 */
@Component
public class IngestHealthIndicator implements HealthIndicator {

    private static final double DEGRADED_THRESHOLD = 0.80;

    private final EventBuffer buffer;
    private final RollupEngine rollupEngine;

    public IngestHealthIndicator(EventBuffer buffer, RollupEngine rollupEngine) {
        this.buffer = buffer;
        this.rollupEngine = rollupEngine;
    }

    @Override
    public Health health() {
        double saturation = buffer.saturation();

        var builder = saturation >= DEGRADED_THRESHOLD
                ? Health.outOfService()
                : Health.up();

        return builder
                .withDetail("bufferDepth", buffer.depth())
                .withDetail("bufferSaturation", String.format("%.2f", saturation))
                .withDetail("remainingCapacity", buffer.remainingCapacity())
                .withDetail("openWindows", rollupEngine.openWindowCount())
                .build();
    }
}
