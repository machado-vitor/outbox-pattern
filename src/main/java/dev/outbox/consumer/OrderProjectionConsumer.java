package dev.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import dev.outbox.order.Order;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderProjectionConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderProjectionConsumer.class);

    private final JdbcClient jdbc;
    private final ObjectMapper json;

    public OrderProjectionConsumer(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @KafkaListener(topics = "${outbox.topic}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        var eventType = header(record, "event_type");

        if ("order.created".equals(eventType)) {
            apply(json.readValue(record.value(), Order.class), header(record, "event_id"));
        } else {
            log.warn("ignoring unknown event_type={} at offset {}", eventType, record.offset());
        }

        ack.acknowledge();
    }

    private void apply(Order order, String eventId) {
        jdbc.sql("""
                INSERT INTO order_projection (order_id, customer_id, amount_cents, created_at)
                VALUES (:orderId, :customerId, :amountCents, :createdAt)
                ON CONFLICT (order_id) DO UPDATE
                SET customer_id  = EXCLUDED.customer_id,
                    amount_cents = EXCLUDED.amount_cents,
                    created_at   = EXCLUDED.created_at
                """)
                .param("orderId", UUID.fromString(order.id()))
                .param("customerId", order.customerId())
                .param("amountCents", order.amountCents())
                .param("createdAt", order.createdAt())
                .update();

        log.info("projected order={} customer={} event_id={}", order.id(), order.customerId(), eventId);
    }

    private static String header(ConsumerRecord<String, String> record, String key) {
        var header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
