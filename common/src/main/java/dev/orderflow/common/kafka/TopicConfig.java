package dev.orderflow.common.kafka;

import java.util.stream.Stream;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/** Creates missing topics at startup. Every service declares them, so start order does not matter. */
@Configuration
public class TopicConfig {

    /** Each topic plus its dead-letter topic. */
    @Bean
    KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
                Stream.of(Topics.INVENTORY_COMMANDS, Topics.INVENTORY_REPLIES,
                                Topics.PAYMENT_COMMANDS, Topics.PAYMENT_REPLIES)
                        .flatMap(name -> Stream.of(topic(name), topic(Topics.deadLetter(name))))
                        .toArray(NewTopic[]::new));
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
