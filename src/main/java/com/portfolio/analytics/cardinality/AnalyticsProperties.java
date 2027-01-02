package com.portfolio.analytics.cardinality;

import jakarta.validation.constraints.Min;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/** Tunables for ingest, buffering, cardinality control, and rollup. */
@Validated
@ConfigurationProperties(prefix = "analytics")
public class AnalyticsProperties {

    private Ingest ingest = new Ingest();
    private Cardinality cardinality = new Cardinality();
    private Rollup rollup = new Rollup();

    public Ingest getIngest() {
        return ingest;
    }

    public void setIngest(Ingest ingest) {
        this.ingest = ingest;
    }

    public Cardinality getCardinality() {
        return cardinality;
    }

    public void setCardinality(Cardinality cardinality) {
        this.cardinality = cardinality;
    }

    public Rollup getRollup() {
        return rollup;
    }

    public void setRollup(Rollup rollup) {
        this.rollup = rollup;
    }

    public static class Ingest {
        /**
         * Bounded queue depth, and therefore the load-shedding threshold. Once full, ingest returns
         * 503 rather than queueing. An unbounded queue does not remove backpressure - it converts
         * it into an OutOfMemoryError later, after latency has already collapsed.
         */
        @Min(1)
        private int queueCapacity = 100_000;

        /** Events per Kafka batch. Larger batches amortise the round trip; too large adds latency. */
        @Min(1)
        private int batchSize = 500;

        /** Flush a partial batch after this long, so a quiet tenant's events are never stranded. */
        private Duration maxBatchDelay = Duration.ofMillis(200);

        /** Maximum events accepted in one HTTP request. */
        @Min(1)
        private int maxEventsPerRequest = 1000;

        /** How long a producer may wait for queue space before the event is shed. */
        private Duration offerTimeout = Duration.ofMillis(50);

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public Duration getMaxBatchDelay() {
            return maxBatchDelay;
        }

        public void setMaxBatchDelay(Duration maxBatchDelay) {
            this.maxBatchDelay = maxBatchDelay;
        }

        public int getMaxEventsPerRequest() {
            return maxEventsPerRequest;
        }

        public void setMaxEventsPerRequest(int maxEventsPerRequest) {
            this.maxEventsPerRequest = maxEventsPerRequest;
        }

        public Duration getOfferTimeout() {
            return offerTimeout;
        }

        public void setOfferTimeout(Duration offerTimeout) {
            this.offerTimeout = offerTimeout;
        }
    }

    public static class Cardinality {
        @Min(1)
        private int maxValuesPerDimension = 10_000;

        @Min(1)
        private int maxDimensionsPerEvent = 20;

        /** Distinct dimension names remembered per tenant. Names beyond it are dropped. */
        @Min(1)
        private int maxDimensionsPerTenant = 50;

        /** Longest dimension name or value. A longer value is collapsed, a longer name dropped. */
        @Min(1)
        private int maxLength = 256;

        public int getMaxValuesPerDimension() {
            return maxValuesPerDimension;
        }

        public void setMaxValuesPerDimension(int maxValuesPerDimension) {
            this.maxValuesPerDimension = maxValuesPerDimension;
        }

        public int getMaxDimensionsPerEvent() {
            return maxDimensionsPerEvent;
        }

        public void setMaxDimensionsPerEvent(int maxDimensionsPerEvent) {
            this.maxDimensionsPerEvent = maxDimensionsPerEvent;
        }

        public int getMaxDimensionsPerTenant() {
            return maxDimensionsPerTenant;
        }

        public void setMaxDimensionsPerTenant(int maxDimensionsPerTenant) {
            this.maxDimensionsPerTenant = maxDimensionsPerTenant;
        }

        public int getMaxLength() {
            return maxLength;
        }

        public void setMaxLength(int maxLength) {
            this.maxLength = maxLength;
        }
    }

    public static class Rollup {
        /** Tumbling window size. Aggregates are keyed on the floor of eventTime to this. */
        private Duration windowSize = Duration.ofMinutes(1);

        /**
         * How long after a window closes we still accept events for it. Mobile clients buffer while
         * offline, so a zero grace period would discard legitimate data; too long and no window can
         * ever be treated as final.
         */
        private Duration lateGracePeriod = Duration.ofMinutes(5);

        /** How often accumulated windows are flushed to storage. */
        private Duration flushInterval = Duration.ofSeconds(10);

        public Duration getWindowSize() {
            return windowSize;
        }

        public void setWindowSize(Duration windowSize) {
            this.windowSize = windowSize;
        }

        public Duration getLateGracePeriod() {
            return lateGracePeriod;
        }

        public void setLateGracePeriod(Duration lateGracePeriod) {
            this.lateGracePeriod = lateGracePeriod;
        }

        public Duration getFlushInterval() {
            return flushInterval;
        }

        public void setFlushInterval(Duration flushInterval) {
            this.flushInterval = flushInterval;
        }
    }
}
