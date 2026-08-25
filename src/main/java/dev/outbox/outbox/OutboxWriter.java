package dev.outbox.outbox;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Component
public class OutboxWriter {

    private static final String INSERT_SQL = """
            INSERT INTO outbox (event_id, aggregate_id, event_type, payload)
            VALUES (:eventId, :aggregateId, :eventType, CAST(:payload AS jsonb))
            RETURNING id
            """;

    private final JdbcClient jdbc;

    public OutboxWriter(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public record NewEvent(String aggregateId, String eventType, String payload) {
    }

    public long write(NewEvent event) {
        requireTransaction();

        return jdbc.sql(INSERT_SQL)
                .param("eventId", UUID.randomUUID())
                .param("aggregateId", event.aggregateId())
                .param("eventType", event.eventType())
                .param("payload", event.payload())
                .query(Long.class)
                .single();
    }

    private void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    "OutboxWriter.write must run in the same transaction as the state change it announces");
        }
    }
}
