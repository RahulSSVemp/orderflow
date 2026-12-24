package dev.orderflow.common.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/** Creates missing topics at startup. Every service declares them, so start order does not matter. */
@Configuration
public class TopicConfig {

    @Bean
    KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.INVENTORY_COMMANDS),
                topic(Topics.INVENTORY_REPLIES),
                topic(Topics.PAYMENT_COMMANDS),
                topic(Topics.PAYMENT_REPLIES));
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
