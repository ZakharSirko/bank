package ua.edu.transfer.fraud.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Topic names from application.properties (app.kafka.topics.*). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record TopicProperties(
        String fraudCommands,
        String fraudEvents,
        String transferEvents,
        String choreography
) {
}
