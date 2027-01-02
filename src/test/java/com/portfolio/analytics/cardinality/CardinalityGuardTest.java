package com.portfolio.analytics.cardinality;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The cardinality guard is the component that stops one client bug from killing the service, so its
 * behaviour under abuse is tested directly.
 */
class CardinalityGuardTest {

    private CardinalityGuard guard;

    @BeforeEach
    void setUp() {
        var props = new AnalyticsProperties();
        props.getCardinality().setMaxValuesPerDimension(100);
        props.getCardinality().setMaxDimensionsPerEvent(5);
        props.getCardinality().setMaxDimensionsPerTenant(10);
        props.getCardinality().setMaxLength(50);
        guard = new CardinalityGuard(props, new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("values within the budget pass through untouched")
    void normalValuesAreUnchanged() {
        var result = guard.sanitise("t1", Map.of("country", "US", "device", "mobile"));

        assertThat(result).containsEntry("country", "US").containsEntry("device", "mobile");
    }

    @Test
    @DisplayName("values beyond the limit collapse to __other__ instead of exploding the key space")
    void overflowValuesCollapse() {
        // Simulate the classic bug: a unique id used as a dimension.
        for (int i = 0; i < 100; i++) {
            guard.sanitise("t1", Map.of("user_id", "user-" + i));
        }
        assertThat(guard.trackedValues("t1", "user_id")).isEqualTo(100);

        var overflow = guard.sanitise("t1", Map.of("user_id", "user-99999"));

        assertThat(overflow.get("user_id")).isEqualTo(CardinalityGuard.OVERFLOW_VALUE);
        assertThat(guard.trackedValues("t1", "user_id"))
                .as("tracking must STOP growing — the guard cannot become the leak it prevents")
                .isEqualTo(100);
    }

    @Test
    @DisplayName("the event is kept, not dropped — totals must never fall because of a bad dimension")
    void overflowKeepsTheEventItself() {
        for (int i = 0; i < 150; i++) {
            guard.sanitise("t1", Map.of("session", "s" + i));
        }

        var result = guard.sanitise("t1", Map.of("session", "s-new", "country", "US"));

        assertThat(result).hasSize(2);
        assertThat(result.get("session")).isEqualTo(CardinalityGuard.OVERFLOW_VALUE);
        assertThat(result.get("country"))
                .as("a well-behaved dimension on the same event is unaffected")
                .isEqualTo("US");
    }

    @Test
    @DisplayName("already-seen values keep passing after the limit is reached")
    void knownValuesStillPassAfterOverflow() {
        guard.sanitise("t1", Map.of("country", "US"));
        for (int i = 0; i < 200; i++) {
            guard.sanitise("t1", Map.of("country", "junk-" + i));
        }

        assertThat(guard.sanitise("t1", Map.of("country", "US")).get("country"))
                .as("a legitimate high-traffic value must not be collapsed just because junk arrived")
                .isEqualTo("US");
    }

    @Test
    @DisplayName("budgets are per tenant, so one tenant's bug cannot starve another")
    void budgetsAreIsolatedPerTenant() {
        for (int i = 0; i < 200; i++) {
            guard.sanitise("noisy-tenant", Map.of("id", "v" + i));
        }

        var quiet = guard.sanitise("quiet-tenant", Map.of("id", "v1"));

        assertThat(quiet.get("id")).isEqualTo("v1");
        assertThat(guard.trackedValues("quiet-tenant", "id")).isEqualTo(1);
    }

    @Test
    @DisplayName("dimension WIDTH is bounded too — 500 dimension names is as bad as 500 values")
    void excessDimensionsAreDropped() {
        var wide = new LinkedHashMap<String, String>();
        for (int i = 0; i < 50; i++) {
            wide.put("dim" + i, "value");
        }

        var result = guard.sanitise("t1", wide);

        assertThat(result).hasSize(5);
    }

    @Test
    @DisplayName("names made up per event are dropped once the tenant has used its budget")
    void generatedNamesAreBounded() {
        for (int i = 0; i < 1000; i++) {
            guard.sanitise("t1", Map.of("user_" + i, "x"));
        }

        assertThat(guard.sanitise("t1", Map.of("user_1000", "x"))).isEmpty();
        assertThat(guard.trackedValues("t1", "user_1000")).isZero();
        assertThat(guard.sanitise("t1", Map.of("user_3", "y")))
                .as("a name already in use keeps working")
                .containsEntry("user_3", "y");
        assertThat(guard.sanitise("t2", Map.of("country", "US")))
                .as("another tenant has its own budget")
                .containsEntry("country", "US");
    }

    @Test
    @DisplayName("very long names and values are never kept in memory")
    void longTextIsNotTracked() {
        String tooLong = "x".repeat(51);

        assertThat(guard.sanitise("t1", Map.of("page", tooLong)))
                .containsEntry("page", CardinalityGuard.OVERFLOW_VALUE);
        assertThat(guard.trackedValues("t1", "page")).isZero();
        assertThat(guard.sanitise("t1", Map.of(tooLong, "value"))).isEmpty();
    }

    @Test
    @DisplayName("null and empty dimension maps are handled without special-casing at call sites")
    void handlesNullAndEmpty() {
        assertThat(guard.sanitise("t1", null)).isEmpty();
        assertThat(guard.sanitise("t1", Map.of())).isEmpty();
    }

    @Test
    @DisplayName("a null dimension value becomes empty string rather than a NullPointerException")
    void nullValuesAreNormalised() {
        var dims = new LinkedHashMap<String, String>();
        dims.put("country", null);

        assertThat(guard.sanitise("t1", dims)).containsEntry("country", "");
    }

    @Test
    @DisplayName("under concurrent abuse the tracked set stays bounded near the limit")
    void staysBoundedUnderConcurrency() throws Exception {
        // The guard deliberately does NOT lock the size check, so a few threads can slip past it
        // simultaneously. This asserts the guarantee that is actually claimed: growth is bounded at
        // the order-of-magnitude level, not that the count is exactly the limit. Locking to make it
        // exact would serialise every event in the service.
        int threads = 32;
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                final int offset = t * 1000;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        for (int i = 0; i < 1000; i++) {
                            guard.sanitise("t1", Map.of("id", "v" + (offset + i)));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(guard.trackedValues("t1", "id"))
                .as("32,000 distinct values offered against a limit of 100 — growth must be bounded")
                .isGreaterThanOrEqualTo(100)
                .isLessThan(200);
    }

    @Test
    @DisplayName("reset clears tracking so yesterday's burst does not penalise today")
    void resetClearsTracking() {
        for (int i = 0; i < 150; i++) {
            guard.sanitise("t1", Map.of("campaign", "c" + i));
        }
        assertThat(guard.sanitise("t1", Map.of("campaign", "brand-new")).get("campaign"))
                .isEqualTo(CardinalityGuard.OVERFLOW_VALUE);

        guard.reset();

        assertThat(guard.sanitise("t1", Map.of("campaign", "brand-new")).get("campaign"))
                .isEqualTo("brand-new");
    }
}
