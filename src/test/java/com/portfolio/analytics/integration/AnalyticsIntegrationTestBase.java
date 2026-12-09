package com.portfolio.analytics.integration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Real Postgres and real Kafka.
 *
 * <p>Postgres in particular cannot be substituted here: the schema relies on declarative range
 * partitioning, a {@code GENERATED ALWAYS AS ... STORED} column, {@code jsonb} containment, GIN
 * indexes, and {@code INSERT ... ON CONFLICT DO UPDATE}. None of those exist in H2. A test against
 * an in-memory substitute would pass while the production schema was invalid.
 */
public abstract class AnalyticsIntegrationTestBase {

    protected static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("analytics")
                    .withUsername("analytics")
                    .withPassword("analytics");

    protected static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }
}
