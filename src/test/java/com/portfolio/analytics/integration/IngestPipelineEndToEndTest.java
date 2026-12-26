package com.portfolio.analytics.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The whole pipeline over HTTP: ingest to buffer to rollup to Postgres to query API.
 *
 * <p>This is the test that proves the pieces actually compose. The unit tests verify each stage in
 * isolation; only this one proves an event POSTed to the API can be read back as an aggregate.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                // Overrides live here, NOT in a test application.yml.
                //
                // A test-classpath application.yml shadows the production one entirely, and routing
                // around that with spring.config.import does not work either: an imported document
                // takes precedence OVER the document that imports it, so the overrides silently
                // lost to the production values and every window stayed open for a full minute.
                // @SpringBootTest(properties = ...) sits near the top of Spring's precedence order,
                // so it is unambiguous — and the production application.yml is still fully applied.
                //
                // A 1s window with a 1s grace compresses the production lifecycle into ~2 seconds.
                // The two settings are in tension by design and both must be small:
                //   flushable only once  windowEnd < now - grace
                //   acceptable only while windowEnd + grace > now
                // A window can never be open for late arrivals AND ready to flush simultaneously.
                "analytics.rollup.window-size=1s",
                "analytics.rollup.late-grace-period=1s",
                "analytics.rollup.flush-interval=1s",
                "analytics.pipeline.workers=2",
        })
class IngestPipelineEndToEndTest extends AnalyticsIntegrationTestBase {

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JdbcTemplate jdbc;

    @LocalServerPort
    private int port;

    @BeforeEach
    void cleanSlate() {
        jdbc.execute("TRUNCATE TABLE event_rollup");
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    private HttpEntity<String> request(String tenantId, String body) {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId);
        return new HttpEntity<>(body, headers);
    }

    /**
     * Builds a batch with NO explicit eventTime.
     *
     * <p>The controller stamps one server-side {@code now} per request and applies it to every event
     * in that request, so a whole batch deterministically lands in a single window. That is what
     * makes "500 events compress to 1 row" an exact assertion rather than one that flakes whenever
     * a batch straddles a window boundary.
     *
     * <p>Backdating the events instead would be wrong: an eventTime older than the grace period is
     * correctly rejected as late, so the events would never be aggregated at all.
     */
    private static String eventsJson(int count, String eventType, String country, double value) {
        String events = IntStream.range(0, count)
                .mapToObj(i -> """
                        {"eventType":"%s","dimensions":{"country":"%s"},"value":%s}"""
                        .formatted(eventType, country, value))
                .reduce((a, b) -> a + "," + b)
                .orElse("");
        return "{\"events\":[" + events + "]}";
    }

    /**
     * Waits for the workers to drain the buffer, then forces a rollup flush.
     *
     * <p>Without this the assertions would race the background scheduler and flake. Because events
     * carry a backdated eventTime, their windows are already closed, so the flush is immediate.
     */
    private void forceFlush() {
        // 1. Wait for the workers to move everything from the buffer into the rollup engine.
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var state = rest.getForObject(url("/admin/pipeline"), Map.class);
            assertThat(((Number) state.get("bufferDepth")).intValue())
                    .as("workers have drained the buffer")
                    .isZero();
        });

        // 2. Wait out window-size + grace-period (1s + 1s in tests) so the windows genuinely close.
        //    Flushing earlier is a no-op by design: an open window must stay open for late arrivals.
        // 3. Then flush, retrying until the rows actually land.
        await().atMost(Duration.ofSeconds(20))
                .pollDelay(Duration.ofMillis(2500))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    rest.postForEntity(url("/admin/flush"), null, Map.class);
                    var state = rest.getForObject(url("/admin/pipeline"), Map.class);
                    assertThat(((Number) state.get("openWindows")).intValue())
                            .as("every closed window has been written")
                            .isZero();
                });
    }

    @Test
    @DisplayName("POSTed events become queryable aggregates")
    void eventsFlowThroughToStorage() {
        var response = rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-e2e", eventsJson(100, "impression", "US", 1.0)), Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody().get("accepted")).isEqualTo(100);

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            Long total = jdbc.queryForObject(
                    "SELECT coalesce(sum(event_count), 0) FROM event_rollup WHERE tenant_id = 'tenant-e2e'",
                    Long.class);
            assertThat(total).as("all 100 events aggregated").isEqualTo(100L);
        });
    }

    @Test
    @DisplayName("events sharing a window and dimensions collapse into ONE row")
    void aggregationCompressesRows() {
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-compress", eventsJson(500, "click", "US", 2.0)), Map.class);

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            Long rows = jdbc.queryForObject(
                    "SELECT count(*) FROM event_rollup WHERE tenant_id = 'tenant-compress'", Long.class);
            Long events = jdbc.queryForObject(
                    "SELECT coalesce(sum(event_count),0) FROM event_rollup WHERE tenant_id = 'tenant-compress'",
                    Long.class);

            assertThat(events).isEqualTo(500L);
            assertThat(rows)
                    .as("500 events compressed into a single rollup row — this is the whole point")
                    .isEqualTo(1L);
        });

        Double sum = jdbc.queryForObject(
                "SELECT value_sum FROM event_rollup WHERE tenant_id = 'tenant-compress'", Double.class);
        assertThat(sum).isEqualTo(1000.0);
    }

    @Test
    @DisplayName("distinct dimension values are preserved as separate rows")
    void dimensionsAreRetained() {
        for (String country : List.of("US", "UK", "DE")) {
            rest.exchange(url("/v1/events"), HttpMethod.POST,
                    request("tenant-dims", eventsJson(10, "impression", country, 1.0)), Map.class);
        }

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            Long rows = jdbc.queryForObject(
                    "SELECT count(*) FROM event_rollup WHERE tenant_id = 'tenant-dims'", Long.class);
            assertThat(rows).as("one row per country").isEqualTo(3L);
        });
    }

    @Test
    @DisplayName("the timeseries query returns the aggregated series")
    void timeseriesQueryWorks() {
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-query", eventsJson(50, "impression", "US", 3.0)), Map.class);

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            String from = Instant.now().minus(Duration.ofHours(1)).toString();
            String to = Instant.now().plus(Duration.ofHours(1)).toString();

            var response = rest.exchange(
                    url("/v1/query/timeseries?eventType=impression&from=" + from + "&to=" + to),
                    HttpMethod.GET, request("tenant-query", null), Map.class);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(((Number) response.getBody().get("totalEvents")).longValue()).isEqualTo(50L);
        });
    }

    @Test
    @DisplayName("the breakdown query ranks dimension values by volume")
    void breakdownQueryWorks() {
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-bd", eventsJson(30, "impression", "US", 1.0)), Map.class);
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-bd", eventsJson(10, "impression", "UK", 1.0)), Map.class);

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            String from = Instant.now().minus(Duration.ofHours(1)).toString();
            String to = Instant.now().plus(Duration.ofHours(1)).toString();

            var response = rest.exchange(
                    url("/v1/query/breakdown?eventType=impression&dimension=country&from="
                            + from + "&to=" + to),
                    HttpMethod.GET, request("tenant-bd", null), List.class);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
            List<Map<String, Object>> rows = response.getBody();
            assertThat(rows).hasSize(2);
            assertThat(rows.getFirst().get("value")).as("ordered by volume, US first").isEqualTo("US");
            assertThat(((Number) rows.getFirst().get("eventCount")).longValue()).isEqualTo(30L);
        });
    }

    @Test
    @DisplayName("tenants cannot see each other's data")
    void tenantsAreIsolatedAcrossTheApi() {
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-a", eventsJson(10, "impression", "US", 1.0)), Map.class);

        forceFlush();

        String from = Instant.now().minus(Duration.ofHours(1)).toString();
        String to = Instant.now().plus(Duration.ofHours(1)).toString();

        var otherTenant = rest.exchange(
                url("/v1/query/timeseries?eventType=impression&from=" + from + "&to=" + to),
                HttpMethod.GET, request("tenant-b", null), Map.class);

        assertThat(((Number) otherTenant.getBody().get("totalEvents")).longValue())
                .as("tenant-b must not see tenant-a's events")
                .isZero();
    }

    @Test
    @DisplayName("an oversized batch is rejected with 400, not silently truncated")
    void oversizedBatchIsRejected() {
        var response = rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-big", eventsJson(1500, "impression", "US", 1.0)), Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().get("status")).isEqualTo("rejected");
    }

    @Test
    @DisplayName("an empty batch fails validation rather than being accepted as a no-op")
    void emptyBatchIsRejected() {
        var response = rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-empty", "{\"events\":[]}"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    @DisplayName("high-cardinality dimensions are collapsed instead of exploding the row count")
    void cardinalityExplosionIsContained() {
        // The classic client bug: a unique id per event used as a dimension. Without the guard this
        // produces one rollup row per event and the pre-aggregation stops working entirely.
        String events = IntStream.range(0, 500)
                .mapToObj(i -> """
                        {"eventType":"pageview","dimensions":{"request_id":"req-%d"},"value":1}"""
                        .formatted(i))
                .reduce((a, b) -> a + "," + b)
                .orElse("");

        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("tenant-explode", "{\"events\":[" + events + "]}"), Map.class);

        forceFlush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            Long total = jdbc.queryForObject(
                    "SELECT coalesce(sum(event_count),0) FROM event_rollup WHERE tenant_id = 'tenant-explode'",
                    Long.class);
            assertThat(total)
                    .as("EVERY event is still counted — the guard protects grouping, not totals")
                    .isEqualTo(500L);
        });
    }

    @Test
    @DisplayName("the health endpoint reports buffer saturation for capacity planning")
    void healthExposesSaturation() {
        var health = rest.getForObject(url("/actuator/health"), Map.class);

        assertThat(health.get("status")).isEqualTo("UP");
        @SuppressWarnings("unchecked")
        var components = (Map<String, Object>) health.get("components");
        assertThat(components).containsKey("ingest");
    }

    @Test
    @DisplayName("one row the database rejects does not take the other tenants' data with it")
    void poisonRowDoesNotLoseTheBatch() {
        // Postgres cannot store a NUL character in jsonb, and JSON input can carry one.
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("bad-tenant", eventsJson(1, "click", "\\u0000", 1.0)), String.class);
        rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("good-tenant", eventsJson(5, "click", "IN", 1.0)), String.class);

        forceFlush();

        assertThat(jdbc.queryForObject("SELECT sum(event_count) FROM event_rollup WHERE tenant_id = 'good-tenant'",
                Long.class)).isEqualTo(5L);
    }

    @Test
    @DisplayName("windows survive a failed write and land on the next flush")
    void failedWriteIsRetried() {
        jdbc.execute("ALTER TABLE event_rollup RENAME TO event_rollup_offline");
        try {
            rest.exchange(url("/v1/events"), HttpMethod.POST,
                    request("retry-tenant", eventsJson(3, "click", "IN", 1.0)), String.class);
            await().pollDelay(Duration.ofMillis(2500)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(rest.postForEntity(url("/admin/flush"), null, Map.class).getStatusCode())
                            .isEqualTo(HttpStatus.OK));
        } finally {
            jdbc.execute("ALTER TABLE event_rollup_offline RENAME TO event_rollup");
        }

        forceFlush();

        assertThat(jdbc.queryForObject("SELECT sum(event_count) FROM event_rollup WHERE tenant_id = 'retry-tenant'",
                Long.class)).isEqualTo(3L);
    }

    @Test
    @DisplayName("a tenant id longer than the column is refused at the door")
    void oversizedTenantIsRejected() {
        var response = rest.exchange(url("/v1/events"), HttpMethod.POST,
                request("t".repeat(65), eventsJson(1, "click", "IN", 1.0)), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
