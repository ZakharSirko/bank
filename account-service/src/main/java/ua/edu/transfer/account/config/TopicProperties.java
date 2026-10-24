package ua.edu.transfer.account.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Назви топіків беруться з application.properties (app.kafka.topics.*). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record TopicProperties(
        String accountCommands,
        String accountReplies,
        String transactionEvents,
        String choreography
) {
}
