package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties(prefix = "transfer.saga")
public record SagaProperties(
        @DefaultValue("10s") Duration stepTimeout,
        @DefaultValue("5") int maxAttempts,
        @DefaultValue("2m") Duration maxBackoff,
        @DefaultValue("50") int scanBatchSize,
        // v2: скільки переказ може «мовчати» в одному стані, перш ніж watchdog позначить його ACTION_REQUIRED
        @DefaultValue("60s") Duration choreographyStallTimeout,
        // допуск: скільки саг можуть одночасно чекати на учасників; більше - нові перекази отримують 429 (0 - без обмеження)
        @DefaultValue("500") int maxInFlight
) {
}
