package ua.edu.transfer.account.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.validation.ConstraintViolationException;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import ua.edu.transfer.common.messaging.PoisonRecordException;
import ua.edu.transfer.account.outbox.OutboxService;

/**
 * Listeners whose messages must not be given up while a database is down: money in transit between shards
 * (account.credits) and the account directory (account.events). Same batch factory as the saga listeners, but a
 * failing record is retried without limit (backoff 0.5 s doubling up to 5 s) instead of going to the DLT after a few
 * attempts; only a poison record (broken JSON, failed validation) goes to the DLT at once.
 */
@Configuration
public class CreditTransitKafkaConfig {

    public static final String PERSISTENT_BATCH_FACTORY = "persistentBatchFactory";

    private final int partitions;

    public CreditTransitKafkaConfig(@Value("${app.kafka.partitions:12}") int partitions) {
        this.partitions = partitions;
    }

    @Bean(PERSISTENT_BATCH_FACTORY)
    ConcurrentKafkaListenerContainerFactory<Object, Object> persistentBatchFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
            ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> staticGroupMembership,
            KafkaTemplate<Object, Object> template) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        factory.setContainerCustomizer(staticGroupMembership);
        ExponentialBackOff backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxInterval(5_000); // max elapsed time: unlimited (default)
        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), backOff);
        handler.addNotRetryableExceptions(JsonProcessingException.class, ConstraintViolationException.class,
                PoisonRecordException.class);
        factory.setCommonErrorHandler(handler);
        return factory;
    }

    @Bean
    NewTopic accountCreditsTopic(TopicProperties topics) {
        return TopicBuilder.name(topics.accountCredits()).partitions(partitions).replicas(1).build();
    }

    @Bean
    NewTopic accountCreditsDlt(TopicProperties topics) {
        return TopicBuilder.name(topics.accountCredits() + ".DLT").partitions(partitions).replicas(1).build();
    }

    @Bean
    NewTopic accountEventsDlt() {
        return TopicBuilder.name(OutboxService.ACCOUNT_EVENTS_TOPIC + ".DLT").partitions(partitions).replicas(1).build();
    }
}
