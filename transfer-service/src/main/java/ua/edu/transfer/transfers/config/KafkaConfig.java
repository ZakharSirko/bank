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

    /** Партицій на топік (app.kafka.partitions): межа паралельності споживачів однієї групи. Ключ запису (transferId /
     *  accountId) визначає партицію, тож порядок подій одного переказу зберігається за будь-якої кількості. */
    private final int partitions;

    public KafkaConfig(@Value("${app.kafka.partitions:12}") int partitions) {
        this.partitions = partitions;
    }

    @Bean
    NewTopic transferEventsTopic(TopicProperties t) {
        return topic(t.transferEvents());
    }

    @Bean
    NewTopic fraudCommandsTopic(TopicProperties t) {
        return topic(t.fraudCommands());
    }

    @Bean
    NewTopic fraudEventsTopic(TopicProperties t) {
        return topic(t.fraudEvents());
    }

    @Bean
    NewTopic accountCommandsTopic(TopicProperties t) {
        return topic(t.accountCommands());
    }

    @Bean
    NewTopic accountRepliesTopic(TopicProperties t) {
        return topic(t.accountReplies());
    }

    @Bean
    NewTopic choreographyTopic(TopicProperties t) {
        return topic(t.choreography());
    }

    @Bean
    NewTopic choreographyDlt(TopicProperties t) {
        return topic(t.choreography() + ".DLT");
    }

    /** DLT мусить мати не менше партицій, ніж джерело: за замовчуванням запис іде в ту саму партицію. */
    @Bean
    NewTopic fraudEventsDlt(TopicProperties t) {
        return topic(t.fraudEvents() + ".DLT");
    }

    @Bean
    NewTopic accountRepliesDlt(TopicProperties t) {
        return topic(t.accountReplies() + ".DLT");
    }

    /**
     * Тимчасові збої (БД недоступна, блокування): 4 повтори з експоненційною паузою, потім у DLT.
     * Отруйні повідомлення (биті JSON, не пройшла валідація): без повторів одразу в DLT,
     * щоб не блокувати партицію.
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
