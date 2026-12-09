package com.portfolio.analytics.rollup;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Persists completed windows.
 *
 * <p><b>Plain JDBC, not JPA.</b> This is a bulk write path with no object graph, no lazy loading,
 * and no need for a persistence context - and Hibernate's dirty-checking and first-level cache would
 * be pure overhead per row. {@code JdbcTemplate.batchUpdate} sends one multi-row statement instead
 * of N round trips, which is the difference between thousands of rows per second and tens.
 *
 * <p><b>Idempotent by UPSERT.</b> The write is
 * {@code ON CONFLICT ... DO UPDATE SET count = existing + excluded}, which makes a flush safely
 * repeatable. That matters because the same logical window can legitimately be written more than
 * once: a late event reopens a bucket after its first flush, and a retry after a partial failure
 * replays a batch. Plain {@code INSERT} would throw on the duplicate key and lose the increment;
 * {@code DO NOTHING} would silently discard the late data. Merging is the only option that is both
 * safe to retry and correct for late arrivals.
 */
@Component
public class RollupWriter {

    private static final Logger log = LoggerFactory.getLogger(RollupWriter.class);

    private static final String UPSERT = """
            INSERT INTO event_rollup
                (tenant_id, event_type, window_start, window_end, dimensions,
                 event_count, value_sum, value_min, value_max)
            VALUES (?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?)
            ON CONFLICT (tenant_id, event_type, window_start, dimensions_hash)
            DO UPDATE SET
                event_count = event_rollup.event_count + EXCLUDED.event_count,
                value_sum   = event_rollup.value_sum   + EXCLUDED.value_sum,
                value_min   = LEAST(event_rollup.value_min, EXCLUDED.value_min),
                value_max   = GREATEST(event_rollup.value_max, EXCLUDED.value_max),
                updated_at  = now()
            """;

    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final Counter rowsWritten;
    private final Counter writeFailures;

    public RollupWriter(JdbcTemplate jdbc, ObjectMapper objectMapper, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.rowsWritten = Counter.builder("analytics.rollup.rows_written").register(registry);
        this.writeFailures = Counter.builder("analytics.rollup.write_failures").register(registry);
    }

    /**
     * Writes a batch of window snapshots in one transaction.
     *
     * @return number of snapshots written
     */
    @Transactional
    public int write(List<RollupEngine.WindowSnapshot> snapshots) {
        if (snapshots.isEmpty()) {
            return 0;
        }

        try {
            jdbc.batchUpdate(UPSERT, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    var s = snapshots.get(i);
                    ps.setString(1, s.tenantId());
                    ps.setString(2, s.eventType());
                    ps.setTimestamp(3, Timestamp.from(s.windowStart()));
                    ps.setTimestamp(4, Timestamp.from(s.windowEnd()));
                    ps.setString(5, toJson(s.dimensions()));
                    ps.setLong(6, s.count());
                    ps.setDouble(7, s.sum());
                    ps.setDouble(8, s.min());
                    ps.setDouble(9, s.max());
                }

                @Override
                public int getBatchSize() {
                    return snapshots.size();
                }
            });

            rowsWritten.increment(snapshots.size());
            return snapshots.size();

        } catch (Exception e) {
            writeFailures.increment();
            log.error("Failed to write {} rollup rows", snapshots.size(), e);
            throw e;
        }
    }

    private String toJson(Map<String, String> dimensions) {
        try {
            // A TreeMap upstream guarantees canonical key ordering, so the same dimension set always
            // serialises to the same JSON text - which is what makes the generated dimensions_hash
            // stable and the ON CONFLICT clause actually match.
            return objectMapper.writeValueAsString(dimensions);
        } catch (Exception e) {
            throw new IllegalStateException("Unable to serialise dimensions", e);
        }
    }

    @SuppressWarnings("unused")
    private Map<String, String> fromJson(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<Map<String, String>>() { });
        } catch (Exception e) {
            return Map.of();
        }
    }
}
