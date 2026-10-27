package ua.edu.transfer.fraud.rules;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.fraud.rules.RulesFixture.*;

/** Each rule on its own: threshold bounds, currencies, weight. */
class FraudRulesTest {

    static List<String> codes(List<RuleHit> hits) {
        return hits.stream().map(RuleHit::code).toList();
    }

    @Nested
    class Amount {
        final AmountRule rule = new AmountRule(properties());

        @Test
        void belowLargeThreshold_noHit() {
            assertThat(rule.evaluate(context("49999.99").build())).isEmpty();
        }

        @Test
        void largeAmount_fromThresholdInclusive_weight60() {
            List<RuleHit> hits = rule.evaluate(context("50000").build());
            assertThat(codes(hits)).containsExactly("LARGE_AMOUNT");
            assertThat(hits.get(0).weight()).isEqualTo(60);
        }

        @Test
        void veryLargeAmount_replacesLarge_weight100() {
            List<RuleHit> hits = rule.evaluate(context("500000").build());
            assertThat(codes(hits)).containsExactly("VERY_LARGE_AMOUNT");
            assertThat(hits.get(0).weight()).isEqualTo(100);
        }

        @Test
        void thresholdsArePerCurrency() {
            assertThat(codes(rule.evaluate(context("1500").currency(CurrencyCode.USD).build()))).containsExactly("LARGE_AMOUNT");
            assertThat(rule.evaluate(context("1500").currency(CurrencyCode.UAH).build())).isEmpty();
        }
    }

    @Nested
    class Velocity {
        final VelocityRule rule = new VelocityRule(properties());

        @Test
        void tenthTransferInWindow_isFine_eleventhTriggersFrequency() {
            assertThat(rule.evaluate(context("100").recent(9, "900").build())).isEmpty();
            List<RuleHit> hits = rule.evaluate(context("100").recent(10, "1000").build());
            assertThat(codes(hits)).containsExactly("HIGH_FREQUENCY");
            assertThat(hits.get(0).weight()).isEqualTo(50);
        }

        @Test
        void totalAmountInWindowAboveLimit_triggersVolume() {
            assertThat(rule.evaluate(context("40000").recent(2, "60000").build())).isEmpty();          // exactly 100 000
            assertThat(codes(rule.evaluate(context("40000.01").recent(2, "60000").build()))).containsExactly("HIGH_VOLUME");
        }

        @Test
        void bothSignals_canFireTogether() {
            assertThat(codes(rule.evaluate(context("5000").recent(12, "99000").build())))
                    .containsExactly("HIGH_FREQUENCY", "HIGH_VOLUME");
        }
    }

    @Nested
    class NewRecipient {
        final NewRecipientRule rule = new NewRecipientRule(properties());

        @Test
        void unknownRecipient_aboveThreshold_weight30() {
            List<RuleHit> hits = rule.evaluate(context("10000").newRecipient().build());
            assertThat(codes(hits)).containsExactly("NEW_RECIPIENT");
            assertThat(hits.get(0).weight()).isEqualTo(30);
        }

        @Test
        void unknownRecipient_smallAmount_orKnownRecipient_noHit() {
            assertThat(rule.evaluate(context("9999.99").newRecipient().build())).isEmpty();
            assertThat(rule.evaluate(context("80000").build())).isEmpty();
        }
    }

    @Nested
    class Blocklist {
        final BlocklistRule rule = new BlocklistRule(properties());

        @Test
        void blockedSourceOrDestination_weight100() {
            assertThat(codes(rule.evaluate(context("1").sourceBlocked().build()))).containsExactly("BLOCKLISTED_ACCOUNT");
            assertThat(codes(rule.evaluate(context("1").destinationBlocked().build()))).containsExactly("BLOCKLISTED_ACCOUNT");
            assertThat(rule.evaluate(context("1").build())).isEmpty();
        }
    }

    @Nested
    class NightTime {
        final NightTimeRule rule = new NightTimeRule(properties());

        @Test
        void largeAmountAtNight_weight20() {
            List<RuleHit> hits = rule.evaluate(context("20000").at(NIGHT).build());
            assertThat(codes(hits)).containsExactly("NIGHT_TIME");
            assertThat(hits.get(0).weight()).isEqualTo(20);
        }

        @Test
        void smallAmountAtNight_orDaytime_noHit() {
            assertThat(rule.evaluate(context("19999").at(NIGHT).build())).isEmpty();
            assertThat(rule.evaluate(context("90000").at(DAY).build())).isEmpty();
        }
    }
}
