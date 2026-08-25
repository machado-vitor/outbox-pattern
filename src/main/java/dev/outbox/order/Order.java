package dev.outbox.order;

import java.time.OffsetDateTime;

import com.fasterxml.jackson.annotation.JsonProperty;

public record Order(
        @JsonProperty("id") String id,
        @JsonProperty("customer_id") String customerId,
        @JsonProperty("amount_cents") long amountCents,
        @JsonProperty("created_at") OffsetDateTime createdAt) {
}
