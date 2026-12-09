package com.portfolio.analytics.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class AnalyticsConfiguration {

    /**
     * Injected rather than calling {@code Instant.now()} inline.
     *
     * <p>Every windowing decision in this service is a function of the current time: which window an
     * event belongs to, whether it is late, whether a window may be flushed. Testing that behaviour
     * against the real clock would mean sleeping for minutes per assertion and would still be flaky.
     * With an injectable clock the tests advance time instantly and deterministically.
     */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    @Primary
    public ObjectMapper analyticsObjectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                // ISO-8601 strings rather than epoch arrays, so payloads stay readable and stable
                // across language ecosystems.
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }
}
