package ua.edu.transfer.account.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Topic names from application.properties (app.kafka.topics.*). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record TopicProperties(
        String accountCommands,
        String accountReplies,
        String transactionEvents,
        String choreography,
        // v3 asynchronous credits between shards (app.saga.settle-mode): credits and their returns
        String accountCredits
) {
}
