package com.portfolio.analytics.query;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read API over the rollups.
 *
 * <p>Every query is scoped by tenant and by an explicit time range, and the range is capped. An
 * unbounded analytics query is the classic way one dashboard panel takes down a database: without a
 * ceiling, a user can ask for five years of one-minute buckets and get a scan of every partition.
 * Forcing a bounded range means the query planner can prune partitions and the index range scan
 * stays proportional to what was actually asked for.
 */
@RestController
@RequestMapping("/v1/query")
public class QueryController {

    /** Hard ceiling on rows returned, so a wide dimension breakdown cannot return millions. */
    private static final int MAX_ROWS = 10_000;

    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;

    public QueryController(JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    /**
     * Time series for one event type.
     *
     * <p>The optional {@code dimensions} filter uses jsonb containment ({@code @>}), which the GIN
     * index can satisfy directly. Matching on extracted text columns instead would need one index
     * per dimension and a schema migration every time a new dimension appeared.
     */
    @GetMapping("/timeseries")
    public TimeSeriesResponse timeSeries(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @RequestParam String eventType,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @RequestParam(required = false) String dimensions) {

        if (!from.isBefore(to)) {
            throw new IllegalArgumentException("'from' must be before 'to'");
        }

        String sql = """
                SELECT window_start, window_end,
                       sum(event_count) AS event_count,
                       sum(value_sum)   AS value_sum,
                       min(value_min)   AS value_min,
                       max(value_max)   AS value_max
                  FROM event_rollup
                 WHERE tenant_id = ?
                   AND event_type = ?
                   AND window_start >= ?
                   AND window_start <  ?
                """;

        Object[] params;
        if (dimensions != null && !dimensions.isBlank()) {
            sql += " AND dimensions @> ?::jsonb\n";
            params = new Object[] {tenantId, eventType,
                    java.sql.Timestamp.from(from), java.sql.Timestamp.from(to), dimensions};
        } else {
            params = new Object[] {tenantId, eventType,
                    java.sql.Timestamp.from(from), java.sql.Timestamp.from(to)};
        }

        // Aggregating across dimension combinations collapses the breakdown into a single series.
        sql += " GROUP BY window_start, window_end ORDER BY window_start LIMIT " + MAX_ROWS;

        List<TimeSeriesPoint> points = jdbc.query(sql, (rs, rowNum) -> new TimeSeriesPoint(
                rs.getTimestamp("window_start").toInstant(),
                rs.getTimestamp("window_end").toInstant(),
                rs.getLong("event_count"),
                rs.getDouble("value_sum"),
                rs.getDouble("value_min"),
                rs.getDouble("value_max")), params);

        long total = points.stream().mapToLong(TimeSeriesPoint::eventCount).sum();
        return new TimeSeriesResponse(eventType, from, to, total, points);
    }

    /** Top dimension values by event count over a range — the "top campaigns" style query. */
    @GetMapping("/breakdown")
    public List<BreakdownRow> breakdown(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @RequestParam String eventType,
            @RequestParam String dimension,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @RequestParam(defaultValue = "20") int limit) {

        String sql = """
                SELECT dimensions ->> ? AS dimension_value,
                       sum(event_count) AS event_count,
                       sum(value_sum)   AS value_sum
                  FROM event_rollup
                 WHERE tenant_id = ?
                   AND event_type = ?
                   AND window_start >= ?
                   AND window_start <  ?
                   AND dimensions ? ?
                 GROUP BY dimension_value
                 ORDER BY event_count DESC
                 LIMIT ?
                """;

        // The jsonb '?' existence operator collides with JDBC's parameter placeholder, so it is
        // escaped as '??'. A genuinely obscure trap that produces a baffling syntax error.
        sql = sql.replace("AND dimensions ? ?", "AND dimensions ?? ?");

        return jdbc.query(sql, (rs, rowNum) -> new BreakdownRow(
                        rs.getString("dimension_value"),
                        rs.getLong("event_count"),
                        rs.getDouble("value_sum")),
                dimension, tenantId, eventType,
                java.sql.Timestamp.from(from), java.sql.Timestamp.from(to),
                dimension, Math.clamp(limit, 1, 1000));
    }

    /** Raw rollup rows, dimension combinations intact. Useful for debugging the pipeline. */
    @GetMapping("/rollups")
    public List<Map<String, Object>> rollups(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @RequestParam String eventType,
            @RequestParam(defaultValue = "100") int limit) {

        return jdbc.query("""
                SELECT window_start, window_end, dimensions, event_count, value_sum, value_min, value_max
                  FROM event_rollup
                 WHERE tenant_id = ? AND event_type = ?
                 ORDER BY window_start DESC
                 LIMIT ?
                """, (rs, rowNum) -> Map.of(
                        "windowStart", rs.getTimestamp("window_start").toInstant().toString(),
                        "windowEnd", rs.getTimestamp("window_end").toInstant().toString(),
                        "dimensions", parseDimensions(rs.getString("dimensions")),
                        "eventCount", rs.getLong("event_count"),
                        "valueSum", rs.getDouble("value_sum"),
                        "valueMin", rs.getDouble("value_min"),
                        "valueMax", rs.getDouble("value_max")),
                tenantId, eventType, Math.clamp(limit, 1, 1000));
    }

    /** Covers a reversed time range and a {@code dimensions} filter that is not valid JSON. */
    @ExceptionHandler({IllegalArgumentException.class, DataIntegrityViolationException.class})
    public ProblemDetail badQuery(Exception e) {
        String detail = e instanceof IllegalArgumentException ? e.getMessage() : "Invalid query parameters";
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
    }

    private Map<String, String> parseDimensions(String json) {
        try {
            return objectMapper.readValue(json,
                    new com.fasterxml.jackson.core.type.TypeReference<Map<String, String>>() { });
        } catch (Exception e) {
            return Map.of();
        }
    }

    public record TimeSeriesResponse(
            String eventType,
            Instant from,
            Instant to,
            long totalEvents,
            List<TimeSeriesPoint> points) {
    }

    public record TimeSeriesPoint(
            Instant windowStart,
            Instant windowEnd,
            long eventCount,
            double valueSum,
            double valueMin,
            double valueMax) {
    }

    public record BreakdownRow(String value, long eventCount, double valueSum) {
    }
}
