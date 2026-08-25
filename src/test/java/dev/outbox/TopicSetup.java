package dev.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

/// Creates the topic each test class publishes to, with the same partition
/// count `make topic` uses, before the consumer starts looking for it. The
/// broker in tests has auto-creation switched off, exactly like the one in
/// docker-compose.yml.
@TestConfiguration(proxyBeanMethods = false)
class TopicSetup {

    @Bean
    NewTopic outboxTopic(OutboxProperties props) {
        return TopicBuilder.name(props.topic()).partitions(3).replicas(1).build();
    }
}
