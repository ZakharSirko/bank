package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties(prefix = "transfer.saga")
public record SagaProperties(
        @DefaultValue("10s") Duration stepTimeout,
        @DefaultValue("5") int maxAttempts,
        @DefaultValue("2m") Duration maxBackoff,
        @DefaultValue("50") int scanBatchSize
) {
}
