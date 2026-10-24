package ua.edu.transfer.fraud.rules;

import org.springframework.boot.context.properties.ConfigurationProperties;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Map;

/**
 * Пороги й ваги правил (префікс "fraud"). Суми задаються окремо для кожної валюти: конвертації між
 * валютами в системі немає, а "велика сума" в UAH і в USD - різні числа.
 */
@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(Score score, Rules rules) {

    /** score >= review -> ручна перевірка; score >= reject -> відмова. */
    public record Score(int review, int reject) {
    }

    public record Rules(Amount amount, Velocity velocity, NewRecipient newRecipient, Blocklist blocklist, Night night) {
    }

    public record Amount(Map<CurrencyCode, BigDecimal> large, Map<CurrencyCode, BigDecimal> veryLarge,
                         int largeWeight, int veryLargeWeight) {
    }

    /** Ковзне вікно по ініціатору: кількість переказів і їхня сума. */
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
