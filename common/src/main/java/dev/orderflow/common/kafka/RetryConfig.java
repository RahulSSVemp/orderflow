package dev.orderflow.common.kafka;

import java.time.Duration;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

/**
 * What happens when handling a message throws: wait and retry a few times, then move the message to
 * the dead-letter topic so the messages behind it can continue.
 *
 * <p>The retries block the partition on purpose. That keeps the messages of an order in sequence.
 */
@Configuration
public class RetryConfig {

    private static final long DEAD_LETTER_RETRY_MS = 5000;
    private static final long CONFLICT_RETRY_MS = 20;
    private static final long CONFLICT_MAX_RETRIES = 50;

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka,
                                     @Value("${orderflow.retry.initial-interval}") Duration initialInterval,
                                     @Value("${orderflow.retry.max-retries}") int maxRetries) {
        var toDeadLetterTopic = new DeadLetterPublishingRecoverer(kafka,
                (record, exception) -> new TopicPartition(Topics.deadLetter(record.topic()), record.partition()));

        var backOff = new ExponentialBackOff(initialInterval.toMillis(), 2);
        backOff.setMaxAttempts(maxRetries);

        var handler = new DefaultErrorHandler(toDeadLetterTopic, backOff);
        // Unreadable JSON will not get better by waiting.
        handler.addNotRetryableExceptions(JacksonException.class);
        handler.setBackOffFunction((record, exception) -> {
            // Dead letters have nowhere further to go. If saving one fails, keep trying.
            if (Topics.isDeadLetter(record.topic())) {
                return new FixedBackOff(DEAD_LETTER_RETRY_MS, FixedBackOff.UNLIMITED_ATTEMPTS);
            }
            // Someone else changed the same row first. That is normal, and is worth trying again at once.
            if (exception.getCause() instanceof OptimisticLockingFailureException) {
                return new FixedBackOff(CONFLICT_RETRY_MS, CONFLICT_MAX_RETRIES);
            }
            return null; // the exponential back-off above
        });
        return handler;
    }
}
