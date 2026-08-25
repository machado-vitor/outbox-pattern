package dev.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClientResponseException;

import dev.outbox.order.Order;
import dev.outbox.order.OrderService;
import dev.outbox.outbox.OutboxWriter;

/// The application running the way it runs in production: the relay polling on
/// its own timer, the consumer reading the topic back. Nothing here calls the
/// relay by hand.
@TestPropertySource(properties = {
        "outbox.topic=order.events.e2e",
        "spring.kafka.consumer.group-id=order-projection-e2e",
        // Same behaviour as the 1s default, just less waiting around.
        "outbox.relay.poll-interval-ms=200"
})
class OutboxEndToEndTests extends IntegrationTest {

    @Autowired
    OrderService orders;

    @Autowired
    OutboxWriter outbox;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Test
    void anOrderIsWrittenPublishedAndProjected() {
        var order = createOrder("cust-happy", 12_500);

        awaitProjected(1);

        assertThat(unpublishedCount()).isZero();
        assertThat(publishedCount()).isEqualTo(1);

        // The projection is built only from the topic — the consumer never
        // reads the orders table — so a matching row here means the event
        // really made the round trip.
        record Projected(String customerId, long amountCents) {
        }

        var projected = jdbc.sql("SELECT customer_id, amount_cents FROM order_projection WHERE order_id = :id")
                .param("id", UUID.fromString(order.id()))
                .query((rs, n) -> new Projected(rs.getString("customer_id"), rs.getLong("amount_cents")))
                .single();

        assertThat(projected).isEqualTo(new Projected("cust-happy", 12_500));

        var fetched = http.get().uri("/orders/{id}", order.id()).retrieve().body(String.class);
        assertThat(json.readValue(fetched, Order.class).id()).isEqualTo(order.id());
    }

    @Test
    void theMessageIsKeyedByOrderIdAndCarriesAStableEventId() {
        try (var consumer = topicConsumer()) {
            consumer.poll(Duration.ofSeconds(1)); // force the assignment first

            var order = createOrder("cust-contract", 777);
            var record = recordFor(consumer, order.id());

            // The key is what keeps two events for the same order on the same
            // partition, which is the only ordering Kafka gives you.
            assertThat(record.key()).isEqualTo(order.id());
            assertThat(header(record, "event_type")).isEqualTo("order.created");
            assertThat(UUID.fromString(header(record, "event_id"))).isNotNull();

            var payload = json.readValue(record.value(), Order.class);
            assertThat(payload.id()).isEqualTo(order.id());
            assertThat(payload.customerId()).isEqualTo("cust-contract");
            assertThat(payload.amountCents()).isEqualTo(777);
            assertThat(payload.createdAt()).isNotNull();
        }
    }

    @Test
    void everyConcurrentOrderIsProjectedExactlyOnce() {
        var total = 50;

        try (var pool = Executors.newFixedThreadPool(8)) {
            for (var i = 0; i < total; i++) {
                var n = i;
                pool.execute(() -> createOrder("cust-" + n, 1000 + n));
            }
        }

        assertThat(orderCount()).isEqualTo(total);
        awaitProjected(total);
        assertThat(unpublishedCount()).isZero();

        var matching = jdbc.sql("""
                SELECT count(*) FROM order_projection p
                JOIN orders o ON o.id = p.order_id
                 AND o.customer_id = p.customer_id
                 AND o.amount_cents = p.amount_cents
                """).query(Long.class).single();
        assertThat(matching).isEqualTo(total);
    }

    /// The ghost event: the transaction that decided to publish rolls back, so
    /// the event must not exist either. Nothing is published because there is
    /// no committed row for the relay to find.
    @Test
    void aRolledBackTransactionLeavesNoOrderAndNoEvent() {
        assertThatThrownBy(() -> tx.execute(status -> {
            orders.create("cust-rollback", 999);
            throw new IllegalStateException("something later in the transaction fails");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(orderCount()).isZero();
        assertThat(unpublishedCount()).isZero();
        assertThat(publishedCount()).isZero();

        await().during(Duration.ofSeconds(1))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(projectedCount()).isZero());
    }

    /// The same guarantee from the other direction: the business write fails
    /// (amount_cents must be positive), so no event is queued.
    @Test
    void aRejectedOrderWritesNeitherRowNorEvent() {
        assertThatThrownBy(() -> createOrder("cust-invalid", 0))
                .isInstanceOf(RestClientResponseException.class);

        assertThat(orderCount()).isZero();
        assertThat(unpublishedCount()).isZero();
    }

    /// The guard that keeps the pattern honest: writing to the outbox outside a
    /// transaction is the dual write again, so it is refused.
    @Test
    void theOutboxRefusesToWriteOutsideATransaction() {
        var event = new OutboxWriter.NewEvent("some-order", "order.created", "{}");

        assertThatThrownBy(() -> outbox.write(event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same transaction");

        assertThat(unpublishedCount()).isZero();
    }

    /// Delivery is at-least-once, so the consumer will see the same event
    /// again. Applying it twice has to land on the same row with the same
    /// contents.
    @Test
    void aRedeliveredEventDoesNotDuplicateTheProjection() throws Exception {
        var order = createOrder("cust-dup", 4200);
        awaitProjected(1);

        var event = jdbc.sql("SELECT event_id, payload FROM outbox WHERE aggregate_id = :id")
                .param("id", order.id())
                .query((rs, n) -> new String[] { rs.getString("event_id"), rs.getString("payload") })
                .single();

        var replay = new ProducerRecord<>(props.topic(), order.id(), event[1]);
        replay.headers().add("event_id", event[0].getBytes(StandardCharsets.UTF_8));
        replay.headers().add("event_type", "order.created".getBytes(StandardCharsets.UTF_8));
        kafka.send(replay).get();

        await().during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> {
                    assertThat(projectedCount()).isEqualTo(1);
                    var amount = jdbc.sql("SELECT amount_cents FROM order_projection WHERE order_id = :id")
                            .param("id", UUID.fromString(order.id()))
                            .query(Long.class)
                            .single();
                    assertThat(amount).isEqualTo(4200);
                });
    }

    // --- reading the topic directly -----------------------------------------

    private KafkaConsumer<String, String> topicConsumer() {
        var consumer = new KafkaConsumer<String, String>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));

        consumer.subscribe(List.of(props.topic()));
        return consumer;
    }

    private ConsumerRecord<String, String> recordFor(KafkaConsumer<String, String> consumer, String key) {
        var deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();

        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(500))) {
                if (key.equals(record.key())) {
                    return record;
                }
            }
        }
        throw new AssertionError("no record with key " + key + " on " + props.topic());
    }

    private static String header(ConsumerRecord<String, String> record, String key) {
        var header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
