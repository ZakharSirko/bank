package ua.edu.transfer.transfers.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.validation.ConstraintViolationException;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
public class KafkaConfig {

    /**
     * Partitions per topic (app.kafka.partitions): the parallelism limit of one consumer group. The record key
     * (transferId / accountId) picks the partition, so the events of one transfer stay ordered with any count.
     */
    private final int partitions;

    public KafkaConfig(@Value("${app.kafka.partitions:12}") int partitions) {
        this.partitions = partitions;
    }

    @Bean
    NewTopic transferEventsTopic(TopicProperties topics) {
        return topic(topics.transferEvents());
    }

    @Bean
    NewTopic fraudCommandsTopic(TopicProperties topics) {
        return topic(topics.fraudCommands());
    }

    @Bean
    NewTopic fraudEventsTopic(TopicProperties topics) {
        return topic(topics.fraudEvents());
    }

    @Bean
    NewTopic accountCommandsTopic(TopicProperties topics) {
        return topic(topics.accountCommands());
    }

    @Bean
    NewTopic accountRepliesTopic(TopicProperties topics) {
        return topic(topics.accountReplies());
    }

    @Bean
    NewTopic choreographyTopic(TopicProperties topics) {
        return topic(topics.choreography());
    }

    @Bean
    NewTopic choreographyDlt(TopicProperties topics) {
        return topic(topics.choreography() + ".DLT");
    }

    /** A DLT needs at least as many partitions as its source: by default a record goes to the same partition. */
    @Bean
    NewTopic fraudEventsDlt(TopicProperties topics) {
        return topic(topics.fraudEvents() + ".DLT");
    }

    @Bean
    NewTopic accountRepliesDlt(TopicProperties topics) {
        return topic(topics.accountReplies() + ".DLT");
    }

    /**
     * Transient failures (database down, lock timeouts): 4 retries with exponential backoff, then the DLT.
     * Poison messages (broken JSON, failed validation): straight to the DLT without retries, so they do not block the partition.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> template) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(5_000);

        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), backOff);
        handler.addNotRetryableExceptions(JsonProcessingException.class, ConstraintViolationException.class);
        return handler;
    }

    private NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}
