package dev.outbox.order;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import dev.outbox.outbox.OutboxWriter;
import tools.jackson.databind.ObjectMapper;

@Service
public class OrderService {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final OutboxWriter outbox;
    private final ObjectMapper json;

    public OrderService(JdbcClient jdbc, TransactionTemplate tx, OutboxWriter outbox, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.outbox = outbox;
        this.json = json;
    }

    public Order create(String customerId, long amountCents) {
        var order = new Order(
                UUID.randomUUID().toString(),
                customerId,
                amountCents,
                OffsetDateTime.now(ZoneOffset.UTC));

        return tx.execute(status -> {
            jdbc.sql("""
                    INSERT INTO orders (id, customer_id, amount_cents, created_at)
                    VALUES (:id, :customerId, :amountCents, :createdAt)
                    """)
                    .param("id", UUID.fromString(order.id()))
                    .param("customerId", order.customerId())
                    .param("amountCents", order.amountCents())
                    .param("createdAt", order.createdAt())
                    .update();

            outbox.write(new OutboxWriter.NewEvent(
                    order.id(), "order.created", json.writeValueAsString(order)));

            return order;
        });
    }

    public Optional<Order> findById(String id) {
        return jdbc.sql("SELECT id, customer_id, amount_cents, created_at FROM orders WHERE id = :id")
                .param("id", UUID.fromString(id))
                .query((rs, rowNum) -> new Order(
                        rs.getString("id"),
                        rs.getString("customer_id"),
                        rs.getLong("amount_cents"),
                        rs.getObject("created_at", OffsetDateTime.class)))
                .optional();
    }
}
