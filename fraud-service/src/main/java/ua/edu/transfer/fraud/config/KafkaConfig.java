package ua.edu.transfer.fraud.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import ua.edu.transfer.common.messaging.KafkaErrorHandling;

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

    // transfer-service declares fraud.commands, fraud.events and transfer.events too; creation is idempotent
    @Bean
    NewTopic fraudCommandsTopic(TopicProperties topics) {
        return topic(topics.fraudCommands());
    }

    @Bean
    NewTopic fraudEventsTopic(TopicProperties topics) {
        return topic(topics.fraudEvents());
    }

    /** v2 (choreography): saga events of a transfer (also declared by transfer-service, idempotently). */
    @Bean
    NewTopic choreographyTopic(TopicProperties topics) {
        return topic(topics.choreography());
    }

    @Bean
    NewTopic transferEventsTopic(TopicProperties topics) {
        return topic(topics.transferEvents());
    }

    /** A DLT needs at least as many partitions as its source: by default a record goes to the same partition. */
    @Bean
    NewTopic fraudCommandsDlt(TopicProperties topics) {
        return topic(topics.fraudCommands() + ".DLT");
    }

    @Bean
    NewTopic transferEventsDlt(TopicProperties topics) {
        return topic(topics.transferEvents() + ".DLT");
    }

    /**
     * Transient failures (database down): 4 retries with exponential backoff, then the DLT.
     * Poison messages (broken JSON, failed validation): straight to the DLT, no retries.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> template) {
        // database unavailable: retried without limit; poison: straight to the DLT; else 4 retries (common)
        return KafkaErrorHandling.errorHandler(template);
    }

    private NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}
