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
        // v2: how long a transfer may stay silent in one state before the watchdog marks it ACTION_REQUIRED
        @DefaultValue("60s") Duration choreographyStallTimeout,
        // admission: how many sagas may wait for participants at once; beyond that new transfers get 429 (0 = unlimited)
        @DefaultValue("500") int maxInFlight
) {
}
