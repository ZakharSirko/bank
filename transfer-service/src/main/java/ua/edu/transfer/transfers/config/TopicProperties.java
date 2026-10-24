package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Назви топіків беруться з application.properties (app.kafka.topics.*). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record TopicProperties(
        String transferEvents,
        String fraudCommands,
        String fraudEvents,
        String accountCommands,
        String accountReplies,
        String choreography
) {
}
