package ua.edu.transfer.fraud.rules;

import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Map;
import java.util.UUID;

import static ua.edu.transfer.fraud.domain.CurrencyCode.*;

/** The same thresholds and weights as application.properties, and a convenient context builder. */
final class RulesFixture {

    /** 12:00 in Kyiv: not night. */
    static final Instant DAY = Instant.parse("2026-10-24T09:00:00Z");
    /** 02:00 in Kyiv (UTC+3 in October, before the switch to winter time). */
    static final Instant NIGHT = Instant.parse("2026-10-23T23:00:00Z");

    private RulesFixture() {
    }

    static Map<CurrencyCode, BigDecimal> money(long uah, long usd, long eur) {
        return Map.of(UAH, BigDecimal.valueOf(uah), USD, BigDecimal.valueOf(usd), EUR, BigDecimal.valueOf(eur));
    }

    static FraudProperties properties() {
        return new FraudProperties(
                new FraudProperties.Score(50, 100),
                new FraudProperties.Rules(
                        new FraudProperties.Amount(money(50_000, 1_500, 1_500), money(500_000, 15_000, 15_000), 60, 100),
                        new FraudProperties.Velocity(Duration.ofMinutes(10), 10, money(100_000, 3_000, 3_000), 50, 50),
                        new FraudProperties.NewRecipient(money(10_000, 300, 300), 30),
                        new FraudProperties.Blocklist(100),
                        new FraudProperties.Night(true, LocalTime.MIDNIGHT, LocalTime.of(6, 0), ZoneId.of("Europe/Kyiv"),
                                money(20_000, 600, 600), 20)));
    }

    static Builder context(String amount) {
        return new Builder(new BigDecimal(amount));
    }

    static final class Builder {
        private final BigDecimal amount;
        private CurrencyCode currency = UAH;
        private Instant at = DAY;
        private long recentCount;
        private BigDecimal recentAmount = BigDecimal.ZERO;
        private boolean recipientKnown = true;
        private boolean sourceBlocked;
        private boolean destinationBlocked;

        Builder(BigDecimal amount) {
            this.amount = amount;
        }

        Builder currency(CurrencyCode currency) { this.currency = currency; return this; }
        Builder at(Instant instant) { this.at = instant; return this; }
        Builder recent(long count, String sum) { this.recentCount = count; this.recentAmount = new BigDecimal(sum); return this; }
        Builder newRecipient() { this.recipientKnown = false; return this; }
        Builder sourceBlocked() { this.sourceBlocked = true; return this; }
        Builder destinationBlocked() { this.destinationBlocked = true; return this; }

        CheckContext build() {
            return new CheckContext(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                    amount, currency, at, recentCount, recentAmount, recipientKnown, sourceBlocked, destinationBlocked);
        }
    }
}
