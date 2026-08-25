package dev.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import dev.outbox.order.Order;

/// Boots the whole application — HTTP API, relay and consumer — against a real
/// Postgres and a real Kafka in Docker. Nothing is mocked: an assertion about
/// what reached the topic is an assertion about a message a broker actually
/// accepted.
///
/// The containers are static, so all test classes share one Postgres and one
/// Kafka for the whole JVM. What is *not* shared:
///
///   - the database rows: every test starts and ends with empty tables;
///   - the topic: each test class publishes to its own, named by its own
///     `outbox.topic` property, so nothing leaks between classes;
///   - the running app: `@DirtiesContext` closes the context at the end of
///     each class. That matters because the relay of a lingering context
///     would keep polling the shared database and drain rows a later class
///     is deliberately leaving unpublished.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TopicSetup.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
abstract class IntegrationTest {

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.6-alpine")
            // The same files `make migrate` applies. One schema, one source.
            .withInitScripts(
                    "db/migration/001_orders.sql",
                    "db/migration/002_outbox.sql",
                    "db/migration/003_projection.sql");

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.1")
            // Off here for the same reason it is off in docker-compose.yml:
            // a topic that appears by accident has whatever partition count
            // the broker felt like, and partition count decides ordering.
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    static {
        Startables.deepStart(POSTGRES, KAFKA).join();
    }

    @DynamicPropertySource
    static void wireContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected ObjectMapper json;

    @Autowired
    protected OutboxProperties props;

    @LocalServerPort
    protected int port;

    protected RestClient http;

    @BeforeEach
    void startFromEmptyTables() {
        http = RestClient.create("http://localhost:" + port);
        emptyTables();
    }

    /// Also after each test, not just before: a row left unpublished here would
    /// be picked up by the first relay sweep of the next context and published
    /// to a topic that class is not looking at.
    @AfterEach
    void leaveEmptyTables() {
        emptyTables();
    }

    private void emptyTables() {
        jdbc.sql("TRUNCATE orders, outbox, order_projection RESTART IDENTITY").update();
    }

    // --- driving the app ----------------------------------------------------

    protected Order createOrder(String customerId, long amountCents) {
        var response = http.post()
                .uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"customer_id\":\"%s\",\"amount_cents\":%d}".formatted(customerId, amountCents))
                .retrieve()
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return json.readValue(response.getBody(), Order.class);
    }

    // --- looking at both sides ----------------------------------------------

    protected long orderCount() {
        return count("SELECT count(*) FROM orders");
    }

    protected long unpublishedCount() {
        return count("SELECT count(*) FROM outbox WHERE published_at IS NULL");
    }

    protected long publishedCount() {
        return count("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL");
    }

    protected long projectedCount() {
        return count("SELECT count(*) FROM order_projection");
    }

    private long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }

    protected void awaitProjected(long expected) {
        await().atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> assertThat(projectedCount()).isEqualTo(expected));
    }
}
