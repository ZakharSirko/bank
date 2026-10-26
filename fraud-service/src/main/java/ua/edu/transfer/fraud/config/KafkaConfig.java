package ua.edu.transfer.fraud.config;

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

    /** Партицій на топік (app.kafka.partitions): межа паралельності споживачів однієї групи. Ключ запису (transferId /
     *  accountId) визначає партицію, тож порядок подій одного переказу зберігається за будь-якої кількості. */
    private final int partitions;

    public KafkaConfig(@Value("${app.kafka.partitions:12}") int partitions) {
        this.partitions = partitions;
    }

    // fraud.commands, fraud.events і transfer.events оголошує й transfer-service; створення ідемпотентне
    @Bean
    NewTopic fraudCommandsTopic(TopicProperties t) {
        return topic(t.fraudCommands());
    }

    @Bean
    NewTopic fraudEventsTopic(TopicProperties t) {
        return topic(t.fraudEvents());
    }

    /** v2 (хореографія): події саги переказу (створює й transfer-service; оголошення ідемпотентне). */
    @Bean
    NewTopic choreographyTopic(TopicProperties t) {
        return topic(t.choreography());
    }

    @Bean
    NewTopic transferEventsTopic(TopicProperties t) {
        return topic(t.transferEvents());
    }

    /** DLT мусить мати не менше партицій, ніж джерело: за замовчуванням запис іде в ту саму партицію. */
    @Bean
    NewTopic fraudCommandsDlt(TopicProperties t) {
        return topic(t.fraudCommands() + ".DLT");
    }

    @Bean
    NewTopic transferEventsDlt(TopicProperties t) {
        return topic(t.transferEvents() + ".DLT");
    }

    /**
     * Тимчасові збої (БД недоступна): 4 повтори з експоненційною паузою, потім у DLT.
     * Отруйні повідомлення (биті JSON, не пройшла валідація): без повторів одразу в DLT.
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
