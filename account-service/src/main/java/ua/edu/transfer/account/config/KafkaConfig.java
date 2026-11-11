package ua.edu.transfer.account.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import ua.edu.transfer.common.messaging.KafkaErrorHandling;

@Configuration
@EnableConfigurationProperties(TopicProperties.class)
public class KafkaConfig {

    /**
     * Partitions per topic (app.kafka.partitions): the parallelism limit of one consumer group. The record key
     * (transferId / accountId) picks the partition, so the events of one transfer stay ordered with any count.
     */
    private final int partitions;

    public KafkaConfig(@Value("${app.kafka.partitions:12}") int partitions) {
        this.partitions = partitions;
    }

    // transfer-service declares the same topics; creation is idempotent, whoever starts first creates them.
    @Bean
    NewTopic accountCommandsTopic(TopicProperties topics) {
        return topic(topics.accountCommands());
    }

    @Bean
    NewTopic accountRepliesTopic(TopicProperties topics) {
        return topic(topics.accountReplies());
    }

    /** v2 (choreography): saga events of a transfer (also declared by transfer-service, idempotently). */
    @Bean
    NewTopic choreographyTopic(TopicProperties topics) {
        return topic(topics.choreography());
    }

    @Bean
    NewTopic transactionEventsTopic(TopicProperties topics) {
        return topic(topics.transactionEvents());
    }

    /** A DLT needs at least as many partitions as its source: by default a record goes to the same partition. */
    @Bean
    NewTopic accountCommandsDlt(TopicProperties topics) {
        return topic(topics.accountCommands() + ".DLT");
    }

    /**
     * Transient failures (database down, lock timeouts): 4 retries with exponential backoff, then the DLT.
     * Poison messages (broken JSON, failed validation): straight to the DLT, no retries.
     * Business refusals (insufficient funds etc.) are not exceptions: they are replies to the orchestrator.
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
