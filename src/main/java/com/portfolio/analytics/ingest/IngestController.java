package com.portfolio.analytics.ingest;

import com.portfolio.analytics.buffer.EventBuffer;
import com.portfolio.analytics.cardinality.AnalyticsProperties;
import com.portfolio.analytics.cardinality.CardinalityGuard;
import com.portfolio.analytics.model.AnalyticsEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The ingest endpoint.
 *
 * <p>Design goal: return to the client as fast as possible. The handler validates, sanitises, and
 * hands the events to a bounded in-memory buffer, then returns. It never waits for Kafka and never
 * touches the database. A tracking pixel or SDK call must not be slowed by the durability of the
 * analytics pipeline behind it.
 *
 * <p>The consequence is an explicit and honest durability trade: events acknowledged with 202 are
 * buffered, not yet persisted, so a hard process kill loses whatever is in the buffer. That is the
 * correct trade for analytics telemetry (where a fraction of a percent of loss is immaterial and
 * latency is not) and would be the wrong trade for orders or payments - which is exactly why App 2
 * in this portfolio uses a transactional outbox instead. Knowing which guarantee a workload
 * actually needs is the decision worth making.
 *
 * <p><b>Partial success is a real outcome.</b> A 1000-event batch where the buffer fills at event
 * 700 returns 207 with the exact count accepted, so the client can retry only the remainder.
 * Returning a flat 503 would make the client resend 700 events it had already delivered.
 */
@RestController
@RequestMapping("/v1/events")
public class IngestController {

    private final EventBuffer buffer;
    private final CardinalityGuard cardinalityGuard;
    private final Clock clock;
    private final int maxEventsPerRequest;

    private final Counter rejectedCounter;
    private final Timer ingestTimer;

    public IngestController(EventBuffer buffer,
                            CardinalityGuard cardinalityGuard,
                            AnalyticsProperties properties,
                            Clock clock,
                            MeterRegistry registry) {
        this.buffer = buffer;
        this.cardinalityGuard = cardinalityGuard;
        this.clock = clock;
        this.maxEventsPerRequest = properties.getIngest().getMaxEventsPerRequest();
        this.rejectedCounter = Counter.builder("analytics.requests.rejected").register(registry);
        this.ingestTimer = Timer.builder("analytics.ingest.duration")
                .description("Time to accept an ingest request, excluding downstream publication")
                .publishPercentiles(0.5, 0.95, 0.99)
                .publishPercentileHistogram()
                .register(registry);
    }

    @PostMapping
    public ResponseEntity<IngestResponse> ingest(
            @RequestHeader("X-Tenant-Id") @NotBlank @Size(max = 64) String tenantId,
            @Valid @RequestBody IngestRequest request) {

        long started = System.nanoTime();
        try {
            if (request.events().size() > maxEventsPerRequest) {
                rejectedCounter.increment();
                return ResponseEntity.badRequest().body(IngestResponse.rejected(
                        "Batch of " + request.events().size() + " exceeds the limit of "
                                + maxEventsPerRequest));
            }

            Instant now = clock.instant();
            int accepted = 0;
            int shed = 0;

            for (EventPayload payload : request.events()) {
                var event = toEvent(tenantId, payload, now);
                if (buffer.offer(event)) {
                    accepted++;
                } else {
                    // Stop at the first rejection. Continuing would keep hammering a full queue and
                    // pay the offer timeout for every remaining event, turning a fast 503 into a
                    // slow one - the opposite of what load shedding is for.
                    shed = request.events().size() - accepted;
                    break;
                }
            }

            if (shed == 0) {
                return ResponseEntity.accepted().body(IngestResponse.accepted(accepted));
            }
            if (accepted == 0) {
                return overloaded(IngestResponse.shed(0, shed));
            }
            return ResponseEntity.status(HttpStatus.MULTI_STATUS)
                    .body(IngestResponse.shed(accepted, shed));

        } finally {
            ingestTimer.record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
        }
    }

    private ResponseEntity<IngestResponse> overloaded(IngestResponse body) {
        rejectedCounter.increment();
        // Retry-After turns an outage into cooperative backoff. Without it, well-meaning clients
        // retry immediately and in lockstep, converting a brief overload into a sustained one.
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "1")
                .body(body);
    }

    private AnalyticsEvent toEvent(String tenantId, EventPayload payload, Instant now) {
        // Client-supplied event time is accepted but bounded. A device with a broken clock reporting
        // the year 2087 would otherwise create a window far in the future that is never flushed and
        // never queried - a slow, silent memory leak. Anything implausible is clamped to now.
        Instant eventTime = payload.eventTime() == null ? now : payload.eventTime();
        if (eventTime.isAfter(now.plus(Duration.ofMinutes(5)))
                || eventTime.isBefore(now.minus(Duration.ofDays(7)))) {
            eventTime = now;
        }

        return new AnalyticsEvent(
                tenantId,
                payload.eventType(),
                eventTime,
                now,
                cardinalityGuard.sanitise(tenantId, payload.dimensions()),
                payload.value() == null ? 1.0 : payload.value());
    }

    /** Batch envelope. Batching is what makes high event rates affordable over HTTP. */
    public record IngestRequest(@NotEmpty @Valid List<EventPayload> events) {
    }

    public record EventPayload(
            @NotBlank @Size(max = 64) String eventType,
            Instant eventTime,
            Map<String, String> dimensions,
            Double value) {
    }

    public record IngestResponse(String status, int accepted, int shed, String message) {

        static IngestResponse accepted(int accepted) {
            return new IngestResponse("accepted", accepted, 0, null);
        }

        static IngestResponse shed(int accepted, int shed) {
            return new IngestResponse("partial", accepted, shed,
                    "Ingest buffer saturated; retry the remaining " + shed + " events");
        }

        static IngestResponse rejected(String message) {
            return new IngestResponse("rejected", 0, 0, message);
        }
    }
}
