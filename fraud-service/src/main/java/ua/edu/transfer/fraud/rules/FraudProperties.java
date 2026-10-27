package ua.edu.transfer.fraud.rules;

import org.springframework.boot.context.properties.ConfigurationProperties;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Map;

/**
 * Rule thresholds and weights (prefix "fraud"). Amounts are set per currency: the system has no currency conversion, and
 * a "large amount" in UAH and in USD are different numbers.
 */
@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(Score score, Rules rules) {

    /** score >= review -> manual review; score >= reject -> refusal. */
    public record Score(int review, int reject) {
    }

    public record Rules(Amount amount, Velocity velocity, NewRecipient newRecipient, Blocklist blocklist, Night night) {
    }

    public record Amount(Map<CurrencyCode, BigDecimal> large, Map<CurrencyCode, BigDecimal> veryLarge,
                         int largeWeight, int veryLargeWeight) {
    }

    /** Sliding window per initiator: number of transfers and their sum. */
    public record Velocity(Duration window, int maxCount, Map<CurrencyCode, BigDecimal> maxAmount,
                           int countWeight, int amountWeight) {
    }

    public record NewRecipient(Map<CurrencyCode, BigDecimal> threshold, int weight) {
    }

    public record Blocklist(int weight) {
    }

    public record Night(boolean enabled, LocalTime from, LocalTime to, ZoneId zone,
                        Map<CurrencyCode, BigDecimal> threshold, int weight) {
    }
}
