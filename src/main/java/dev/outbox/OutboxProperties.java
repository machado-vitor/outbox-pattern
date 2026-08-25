package dev.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "outbox")
public record OutboxProperties(String topic, int batchSize, Relay relay) {

    public record Relay(boolean enabled, long pollIntervalMs) {
    }
}
