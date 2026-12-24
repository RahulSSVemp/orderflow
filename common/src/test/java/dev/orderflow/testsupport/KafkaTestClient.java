package dev.orderflow.testsupport;

import dev.orderflow.common.kafka.MessageHeaders;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.json.JsonMapper;

/** Lets a test play the part of the service on the other side of Kafka. */
public class KafkaTestClient {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final JsonMapper json = JsonMapper.builder().build();
    private final Map<String, Object> config;

    public KafkaTestClient(String bootstrapServers) {
        this.config = Map.of("bootstrap.servers", bootstrapServers, "auto.offset.reset", "earliest");
    }

    /** Sends a new message with its own message ID. */
    public void send(String topic, UUID orderId, Object message) {
        send(topic, orderId, UUID.randomUUID().toString(), json.writeValueAsString(message));
    }

    /** Use the same message ID twice to act like Kafka delivering one message twice. */
    public void send(String topic, UUID orderId, String messageId, Object message) {
        send(topic, orderId, messageId, json.writeValueAsString(message));
    }

    public void sendText(String topic, UUID orderId, String body) {
        send(topic, orderId, UUID.randomUUID().toString(), body);
    }

    private void send(String topic, UUID orderId, String messageId, String body) {
        try (var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            var record = new ProducerRecord<>(topic, orderId.toString(), body);
            record.headers().add(MessageHeaders.MESSAGE_ID, messageId.getBytes(StandardCharsets.UTF_8));
            producer.send(record).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Test could not send to " + topic, e);
        }
    }

    /** Reads the topic from the start until it has seen this many messages for the order. */
    public <T> List<T> awaitMessages(String topic, UUID orderId, Class<T> type, int count) {
        List<T> found = new ArrayList<>();
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (found.size() < count && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (orderId.toString().equals(record.key())) {
                        found.add(json.readValue(record.value(), type));
                    }
                }
            }
        }
        if (found.size() < count) {
            throw new AssertionError("Expected " + count + " messages on " + topic
                    + " for order " + orderId + " but saw " + found);
        }
        return found;
    }
}
