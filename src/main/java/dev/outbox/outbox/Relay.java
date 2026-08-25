package dev.outbox.outbox;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import dev.outbox.OutboxProperties;

@Component
@ConditionalOnProperty(name = "outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
public class Relay {

    private static final Logger log = LoggerFactory.getLogger(Relay.class);

    private static final String CLAIM_SQL = """
            SELECT id, event_id, aggregate_id, event_type, payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :batch
            """;

    private record PendingEvent(long id, String eventId, String aggregateId, String eventType, String payload) {
    }

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxProperties props;

    public Relay(JdbcClient jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
            OutboxProperties props) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${outbox.relay.poll-interval-ms}")
    public void poll() {
        try {
            while (runOnce() == props.batchSize()) {}
        } catch (Exception e) {
            log.error("relay sweep failed, retrying next poll", e);
        }
    }

    int runOnce() {
        return tx.execute(status -> {
            var events = claim();
            var published = new ArrayList<Long>();

            for (var event : events) {
                try {
                    publish(event);
                    published.add(event.id());
                } catch (Exception e) {
                    log.error("publish failed for {}, stopping batch", event.eventId(), e);
                    break;
                }
            }

            if (!published.isEmpty()) {
                jdbc.sql("UPDATE outbox SET published_at = now() WHERE id IN (:ids)")
                        .param("ids", published)
                        .update();
                log.info("published {} event(s)", published.size());
            }
            return published.size();
        });
    }

    private List<PendingEvent> claim() {
        return jdbc.sql(CLAIM_SQL)
                .param("batch", props.batchSize())
                .query((rs, rowNum) -> new PendingEvent(
                        rs.getLong("id"),
                        rs.getString("event_id"),
                        rs.getString("aggregate_id"),
                        rs.getString("event_type"),
                        rs.getString("payload")))
                .list();
    }

    private void publish(PendingEvent event) throws Exception {
        var record = new ProducerRecord<>(props.topic(), event.aggregateId(), event.payload());
        record.headers().add("event_id", event.eventId().getBytes(StandardCharsets.UTF_8));
        record.headers().add("event_type", event.eventType().getBytes(StandardCharsets.UTF_8));
        kafka.send(record).get();
    }
}
