package com.portfolio.analytics.metrics;

import com.portfolio.analytics.buffer.EventBuffer;
import com.portfolio.analytics.cardinality.CardinalityGuard;
import com.portfolio.analytics.ingest.IngestPipeline;
import com.portfolio.analytics.rollup.RollupEngine;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operational endpoints for inspecting and nudging the pipeline during an incident. */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final EventBuffer buffer;
    private final RollupEngine rollupEngine;
    private final CardinalityGuard cardinalityGuard;
    private final IngestPipeline pipeline;
    private final com.portfolio.analytics.cardinality.AnalyticsProperties properties;

    public AdminController(EventBuffer buffer, RollupEngine rollupEngine,
                           CardinalityGuard cardinalityGuard, IngestPipeline pipeline,
                           com.portfolio.analytics.cardinality.AnalyticsProperties properties) {
        this.buffer = buffer;
        this.rollupEngine = rollupEngine;
        this.cardinalityGuard = cardinalityGuard;
        this.pipeline = pipeline;
        this.properties = properties;
    }

    @GetMapping("/pipeline")
    public Map<String, Object> pipelineState() {
        // Effective window settings are included because "why has nothing flushed?" is the first
        // question during an incident, and the answer is almost always a misread of these two.
        return Map.of(
                "bufferDepth", buffer.depth(),
                "bufferSaturation", buffer.saturation(),
                "remainingCapacity", buffer.remainingCapacity(),
                "openWindows", rollupEngine.openWindowCount(),
                "windowSize", properties.getRollup().getWindowSize().toString(),
                "lateGracePeriod", properties.getRollup().getLateGracePeriod().toString());
    }

    /** How close a dimension is to its cardinality budget — the first thing to check on an OOM. */
    @GetMapping("/cardinality")
    public Map<String, Object> cardinality(@RequestParam String tenantId,
                                           @RequestParam String dimension) {
        return Map.of(
                "tenantId", tenantId,
                "dimension", dimension,
                "trackedValues", cardinalityGuard.trackedValues(tenantId, dimension));
    }

    /** Forces a rollup flush. Useful for tests and for draining before a planned shutdown. */
    @PostMapping("/flush")
    public Map<String, Object> flush() {
        pipeline.flushRollups();
        return Map.of("status", "flushed", "openWindows", rollupEngine.openWindowCount());
    }

    @PostMapping("/cardinality/reset")
    public Map<String, String> resetCardinality() {
        cardinalityGuard.reset();
        return Map.of("status", "reset");
    }
}
