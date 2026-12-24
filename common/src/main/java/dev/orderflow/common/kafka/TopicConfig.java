package dev.orderflow.common.kafka;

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
                TopicBuilder.name(Topics.INVENTORY_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build(),
                TopicBuilder.name(Topics.INVENTORY_REPLIES).partitions(Topics.PARTITIONS).replicas(1).build());
    }
}
