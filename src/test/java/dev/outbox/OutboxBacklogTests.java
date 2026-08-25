package dev.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.OffsetDateTime;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

import dev.outbox.outbox.Relay;

/// The same application, but with the relay's timer effectively switched off:
/// every sweep in this class is one a test asked for. That makes the two halves
/// of the pattern visible separately — orders committing while nothing is being
/// published, and then a single sweep draining the backlog.
///
/// This is `make run RELAY=false` followed by a restart, without the waiting.
@TestPropertySource(properties = {
        "outbox.topic=order.events.backlog",
        "spring.kafka.consumer.group-id=order-projection-backlog",
        "outbox.relay.poll-interval-ms=3600000"
})
class OutboxBacklogTests extends IntegrationTest {

    @Autowired
    Relay relay;

    /// The orders are committed and durable; their events are queued in the
    /// same database. Nothing was lost by the relay being down, and nothing was
    /// published that the database does not know about.
    @Test
    void ordersCommitWhileTheirEventsWaitInTheOutbox() {
        createOrders(10);

        assertThat(orderCount()).isEqualTo(10);
        assertThat(unpublishedCount()).isEqualTo(10);
        assertThat(publishedCount()).isZero();

        await().during(Duration.ofSeconds(1))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(projectedCount()).isZero());
    }

    @Test
    void oneSweepDrainsTheWholeBacklog() {
        createOrders(10);
        assertThat(unpublishedCount()).isEqualTo(10);

        relay.poll();

        assertThat(unpublishedCount()).isZero();
        assertThat(publishedCount()).isEqualTo(10);
        awaitProjected(10);
    }

    /// The claim only ever looks at rows with `published_at IS NULL`, so a row
    /// that has been through the relay is invisible to every later sweep. If it
    /// were not, `published_at` would be stamped again.
    @Test
    void aPublishedRowIsNeverClaimedAgain() {
        var order = createOrder("cust-once", 1234);
        relay.poll();
        awaitProjected(1);

        var publishedAt = publishedAt(order.id());
        relay.poll();

        assertThat(publishedAt(order.id())).isEqualTo(publishedAt);
        assertThat(projectedCount()).isEqualTo(1);
    }

    private void createOrders(int count) {
        for (var i = 0; i < count; i++) {
            createOrder("cust-backlog-" + i, 500 + i);
        }
    }

    private OffsetDateTime publishedAt(String aggregateId) {
        return jdbc.sql("SELECT published_at FROM outbox WHERE aggregate_id = :id")
                .param("id", aggregateId)
                .query(OffsetDateTime.class)
                .single();
    }
}
