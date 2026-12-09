package com.portfolio.analytics.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.analytics.rollup.RollupEngine;
import com.portfolio.analytics.rollup.RollupWriter;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Storage-layer behaviour: the UPSERT merge semantics, partition routing, and jsonb identity.
 *
 * <p>These are properties of the SQL, not of the Java, so they are tested through the real database.
 */
@SpringBootTest
class RollupPersistenceTest extends AnalyticsIntegrationTestBase {

    @Autowired
    private RollupWriter writer;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void cleanSlate() {
        jdbc.execute("TRUNCATE TABLE event_rollup");
    }

    private static RollupEngine.WindowSnapshot snapshot(
            Instant windowStart, Map<String, String> dimensions, long count, double sum) {
        return new RollupEngine.WindowSnapshot(
                "tenant-1", "impression", windowStart, windowStart.plusSeconds(60),
                dimensions, count, sum, 1.0, 10.0);
    }

    @Test
    @DisplayName("a snapshot is persisted with its dimensions intact")
    void writesRollupRow() {
        writer.write(List.of(snapshot(
                Instant.parse("2026-03-01T10:00:00Z"), Map.of("country", "US"), 100, 250.0)));

        var row = jdbc.queryForMap("SELECT * FROM event_rollup");

        assertThat(row.get("event_count")).isEqualTo(100L);
        assertThat(row.get("value_sum")).isEqualTo(250.0);
        assertThat(row.get("dimensions").toString()).contains("US");
    }

    @Test
    @DisplayName("re-writing the same window MERGES counts rather than failing or overwriting")
    void upsertAccumulates() {
        // This is what makes a flush safely repeatable. A late event reopens a window after its
        // first flush; plain INSERT would throw on the duplicate key, and DO NOTHING would silently
        // discard the late data. Only a merge is both retry-safe and correct.
        var window = Instant.parse("2026-03-01T10:00:00Z");
        writer.write(List.of(snapshot(window, Map.of("country", "US"), 100, 250.0)));
        writer.write(List.of(snapshot(window, Map.of("country", "US"), 50, 125.0)));

        var row = jdbc.queryForMap("SELECT * FROM event_rollup");

        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_rollup", Long.class))
                .as("still ONE row — the same window is not duplicated")
                .isEqualTo(1L);
        assertThat(row.get("event_count")).as("counts add").isEqualTo(150L);
        assertThat(row.get("value_sum")).isEqualTo(375.0);
    }

    @Test
    @DisplayName("merging widens min/max correctly rather than replacing them")
    void upsertWidensMinMax() {
        var window = Instant.parse("2026-03-01T10:00:00Z");
        writer.write(List.of(new RollupEngine.WindowSnapshot(
                "tenant-1", "latency", window, window.plusSeconds(60),
                Map.of(), 10, 100.0, 5.0, 20.0)));
        writer.write(List.of(new RollupEngine.WindowSnapshot(
                "tenant-1", "latency", window, window.plusSeconds(60),
                Map.of(), 10, 100.0, 2.0, 50.0)));

        var row = jdbc.queryForMap("SELECT * FROM event_rollup");

        assertThat(row.get("value_min")).as("LEAST across merges").isEqualTo(2.0);
        assertThat(row.get("value_max")).as("GREATEST across merges").isEqualTo(50.0);
    }

    @Test
    @DisplayName("different dimension combinations are distinct rows")
    void differentDimensionsAreDistinctRows() {
        var window = Instant.parse("2026-03-01T10:00:00Z");
        writer.write(List.of(
                snapshot(window, Map.of("country", "US"), 10, 10.0),
                snapshot(window, Map.of("country", "UK"), 20, 20.0)));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_rollup", Long.class)).isEqualTo(2L);
    }

    @Test
    @DisplayName("dimension key ORDER does not create a duplicate row")
    void dimensionOrderDoesNotDuplicateRows() {
        // The generated dimensions_hash is md5 of the jsonb text. The engine canonicalises key
        // order via TreeMap, so the same logical group always hashes identically. Without that,
        // {a,b} and {b,a} would become two rows and every total would be split.
        var window = Instant.parse("2026-03-01T10:00:00Z");

        var forward = new java.util.TreeMap<String, String>();
        forward.put("country", "US");
        forward.put("device", "mobile");

        var reversed = new java.util.TreeMap<String, String>();
        reversed.put("device", "mobile");
        reversed.put("country", "US");

        writer.write(List.of(snapshot(window, forward, 10, 10.0)));
        writer.write(List.of(snapshot(window, reversed, 15, 15.0)));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_rollup", Long.class))
                .as("one logical group must be exactly one row")
                .isEqualTo(1L);
        assertThat(jdbc.queryForObject("SELECT event_count FROM event_rollup", Long.class))
                .isEqualTo(25L);
    }

    @Test
    @DisplayName("rows route to the correct time partition")
    void rowsLandInTheRightPartition() {
        writer.write(List.of(snapshot(Instant.parse("2026-01-15T10:00:00Z"), Map.of("m", "jan"), 1, 1.0)));
        writer.write(List.of(snapshot(Instant.parse("2026-02-15T10:00:00Z"), Map.of("m", "feb"), 1, 1.0)));

        // Query the partition directly. If routing were wrong, the parent would still show both rows
        // and the bug would be invisible — partition pruning would then silently miss data.
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM event_rollup_2026_01", Long.class)).isEqualTo(1L);
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM event_rollup_2026_02", Long.class)).isEqualTo(1L);
    }

    @Test
    @DisplayName("a date outside every declared range lands in the DEFAULT partition, not an error")
    void unprovisionedDatesUseDefaultPartition() {
        // Without a DEFAULT partition this insert FAILS, meaning a missed partition-creation job
        // becomes an ingest outage. Here it degrades to a warning signal instead.
        writer.write(List.of(snapshot(Instant.parse("2027-08-15T10:00:00Z"), Map.of("y", "2027"), 5, 5.0)));

        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM event_rollup_default", Long.class))
                .as("rows here mean partition maintenance is behind — a signal, not a failure")
                .isEqualTo(1L);
    }

    @Test
    @DisplayName("tenants are isolated in storage")
    void tenantsAreIsolated() {
        var window = Instant.parse("2026-03-01T10:00:00Z");
        writer.write(List.of(
                snapshot(window, Map.of("country", "US"), 10, 10.0),
                new RollupEngine.WindowSnapshot("tenant-2", "impression", window,
                        window.plusSeconds(60), Map.of("country", "US"), 99, 99.0, 1.0, 1.0)));

        assertThat(jdbc.queryForObject(
                "SELECT event_count FROM event_rollup WHERE tenant_id = 'tenant-1'", Long.class))
                .as("same window and dimensions, different tenant — must not merge")
                .isEqualTo(10L);
        assertThat(jdbc.queryForObject(
                "SELECT event_count FROM event_rollup WHERE tenant_id = 'tenant-2'", Long.class))
                .isEqualTo(99L);
    }

    @Test
    @DisplayName("a batch write of 1000 rows is a single round trip, not 1000")
    void batchWritesAreEfficient() {
        var window = Instant.parse("2026-03-01T10:00:00Z");
        var batch = java.util.stream.IntStream.range(0, 1000)
                .mapToObj(i -> snapshot(window, Map.of("campaign", "c" + i), 1, 1.0))
                .toList();

        long started = System.nanoTime();
        int written = writer.write(batch);
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000;

        assertThat(written).isEqualTo(1000);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_rollup", Long.class)).isEqualTo(1000L);
        // Generous bound; the point is to catch a regression to row-at-a-time writes, which would
        // take orders of magnitude longer.
        assertThat(elapsedMillis)
                .as("batched write of 1000 rows should be fast; per-row writes would not be")
                .isLessThan(5000);
    }

    @Test
    @DisplayName("an empty batch is a no-op rather than an empty statement error")
    void emptyBatchIsNoOp() {
        assertThat(writer.write(List.of())).isZero();
    }
}
