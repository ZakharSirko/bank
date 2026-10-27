package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import ua.edu.transfer.transfers.config.RassProperties;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/** Правило рішення і модель витрат RASS: детерміновані unit-тести (ε = 0, якщо не сказано інше). */
class RassModelTest {

    /** Модель витрат без калібрування холодного старту (початкові значення змішуються з вимірами через EWMA). */
    static RassProperties props(RassProperties.Mode mode, double lambda, double epsilon) {
        return props(mode, lambda, epsilon, false);
    }

    static RassProperties props(RassProperties.Mode mode, double lambda, double epsilon, boolean coldStartCalibration) {
        return new RassProperties(mode, lambda, epsilon, 0.99, 1, 9, 0.1,
                Duration.ofMillis(800), Duration.ofMillis(700), Duration.ofMillis(800), Duration.ofMillis(5), 4, Duration.ofHours(24),
                new BigDecimal("1000"), new BigDecimal("10000"), new BigDecimal("50000"), new BigDecimal("40"),
                RassProperties.Exploration.EPSILON, coldStartCalibration);
    }

    @Test
    void rule_speculatesExactlyWhenExpectedCompensationCostIsBelowWeightedLatencyGain() {
        // p* = λ·ΔL / C_comp = 0.2 · 800 / 1600 = 0.1
        var low = ModePolicy.decide(RassProperties.Mode.ADAPTIVE, 0.09, 1600, 800, 0.2, 0, () -> 0.5);
        var high = ModePolicy.decide(RassProperties.Mode.ADAPTIVE, 0.11, 1600, 800, 0.2, 0, () -> 0.5);

        assertThat(low.mode()).isEqualTo(ModePolicy.SPECULATIVE);
        assertThat(low.reason()).isEqualTo("RULE pC=144<160");
        assertThat(high.mode()).isEqualTo(ModePolicy.CONSERVATIVE);
        assertThat(high.reason()).isEqualTo("RULE pC=176>=160");
    }

    @Test
    void fixedPolicies_ignoreTheModel() {
        assertThat(ModePolicy.decide(RassProperties.Mode.ALWAYS_SPECULATIVE, 0.99, 1600, 800, 0.2, 0.5, () -> 0).mode())
                .isEqualTo(ModePolicy.SPECULATIVE);
        assertThat(ModePolicy.decide(RassProperties.Mode.ALWAYS_CONSERVATIVE, 0.0, 1600, 800, 0.2, 0.5, () -> 0).mode())
                .isEqualTo(ModePolicy.CONSERVATIVE);
    }

    @Test
    void epsilonExploration_isUsedOnlyWithItsProbability() {
        double[] draws = {0.01, 0.7};                         // перше < ε -> дослідження, друге >= 0.5 -> CONSERVATIVE
        int[] i = {0};
        var explored = ModePolicy.decide(RassProperties.Mode.ADAPTIVE, 0.0, 1600, 800, 0.2, 0.05, () -> draws[i[0]++]);
        assertThat(explored.reason()).isEqualTo("EXPLORATION");
        assertThat(explored.mode()).isEqualTo(ModePolicy.CONSERVATIVE); // правило дало б SPECULATIVE (p = 0)

        var exploited = ModePolicy.decide(RassProperties.Mode.ADAPTIVE, 0.0, 1600, 800, 0.2, 0.05, () -> 0.06);
        assertThat(exploited.reason()).startsWith("RULE");
    }

    /** Частка спекулятивних рішень Thompson sampling за n незалежних рішень (C_comp = 1600, ΔL = 800, λ = 0.2: p* = 0.1). */
    private static double speculativeShare(double alpha, double beta, int n, long seed) {
        Random rng = new Random(seed);
        int speculative = 0;
        for (int i = 0; i < n; i++) {
            if (ModePolicy.decideThompson(RassProperties.Mode.ADAPTIVE, alpha, beta, 1600, 800, 0.2, rng).mode()
                    .equals(ModePolicy.SPECULATIVE)) {
                speculative++;
            }
        }
        return (double) speculative / n;
    }

    @Test
    void thompson_withASeededGenerator_isDeterministic() {
        var a = ModePolicy.decideThompson(RassProperties.Mode.ADAPTIVE, 3, 27, 1600, 800, 0.2, new Random(42));
        var b = ModePolicy.decideThompson(RassProperties.Mode.ADAPTIVE, 3, 27, 1600, 800, 0.2, new Random(42));
        assertThat(a).isEqualTo(b);
        assertThat(a.reason()).startsWith("THOMPSON p~=");
        assertThat(speculativeShare(3, 27, 1000, 7)).isEqualTo(speculativeShare(3, 27, 1000, 7));
    }

    @Test
    void thompson_followsThePosterior_farFromTheThresholdAlmostNeverExplores() {
        assertThat(speculativeShare(2, 98, 2000, 1)).isGreaterThan(0.99);   // p ≈ 0.02 < p* = 0.1
        assertThat(speculativeShare(60, 140, 2000, 2)).isLessThan(0.001);   // p = 0.3 > p*
    }

    @Test
    void thompson_explorationShrinksAsThePosteriorConcentrates() {
        // справжнє p = 0.3 (спекуляція невигідна); після n спостережень з апріорним Beta(1, 9): α = 1 + 0.3n, β = 9 + 0.7n
        double afterFew = speculativeShare(1 + 0.3 * 5, 9 + 0.7 * 5, 4000, 3);
        double afterMany = speculativeShare(1 + 0.3 * 100, 9 + 0.7 * 100, 4000, 4);
        assertThat(afterFew).isGreaterThan(0.1);   // мало даних: «помилковий» режим ще часто
        assertThat(afterMany).isLessThan(0.005);   // ε-greedy з ε = 0.05 помилявся б у 2.5 % незалежно від даних
    }

    @Test
    void betaSampler_hasTheRightMean() {
        Random rng = new Random(11);
        double sum = 0;
        for (int i = 0; i < 20_000; i++) {
            sum += ModePolicy.sampleBeta(2, 8, rng);
        }
        assertThat(sum / 20_000).isCloseTo(0.2, within(0.005));
        assertThat(ModePolicy.sampleBeta(0.5, 0.5, rng)).isBetween(0.0, 1.0);   // форма < 1 - через Gamma(k + 1)
    }

    @Test
    void thompson_fixedPoliciesIgnoreTheModel() {
        assertThat(ModePolicy.decideThompson(RassProperties.Mode.ALWAYS_CONSERVATIVE, 1, 99, 1600, 800, 0.2, new Random(1))
                .reason()).isEqualTo("FIXED_CONSERVATIVE");
        assertThat(ModePolicy.decideThompson(RassProperties.Mode.ALWAYS_SPECULATIVE, 99, 1, 1600, 800, 0.2, new Random(1))
                .reason()).isEqualTo("FIXED_SPECULATIVE");
    }

    @Test
    void costModel_ewmaOfMeasuredLatencies_andCompensationCost() {
        CostModel costs = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0), new SimpleMeterRegistry());
        assertThat(costs.latencyGainMs()).isEqualTo(800);
        assertThat(costs.compensationCostMs()).isEqualTo(700 + 800 + 4 * 5);

        costs.observeFraudLatency(Duration.ofMillis(1800));      // 0.9·800 + 0.1·1800 = 900
        costs.observeReleaseLatency(Duration.ofMillis(200));     // 0.9·700 + 0.1·200 = 650
        assertThat(costs.latencyGainMs()).isCloseTo(800, within(1e-9)); // min(F = 900, R = 800)
        assertThat(costs.compensationCostMs()).isCloseTo(650 + 900 + 20, within(1e-9));
    }

    @Test
    void latencyGain_isTheShorterOfTheTwoParallelSteps() {
        // послідовно F + R, паралельно max(F, R): виграш = min(F, R). Повільний антифрод при швидкому резерві майже нічого
        // не виграє від паралельності - саме цей випадок перша версія моделі (ΔL = F) переоцінювала
        CostModel costs = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0), new SimpleMeterRegistry());
        for (int i = 0; i < 200; i++) {
            costs.observeFraudLatency(Duration.ofMillis(300));
            costs.observeReserveLatency(Duration.ofMillis(10));
        }
        assertThat(costs.latencyGainMs()).isCloseTo(10, within(0.01));
        // марний резерв утримується, доки не прийде відмова антифроду: у C_comp - затримка антифроду, не резерву
        assertThat(costs.compensationCostMs()).isCloseTo(700 + 300 + 20, within(0.01));
    }

    @Test
    void coldStartCalibration_firstMeasurementReplacesThePrior() {
        CostModel costs = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0, true), new SimpleMeterRegistry());
        assertThat(costs.latencyGainMs()).isEqualTo(800);             // до вимірів - початкові значення
        assertThat(costs.compensationCostMs()).isEqualTo(700 + 800 + 20);

        costs.observeFraudLatency(Duration.ofMillis(120));             // перший вимір замінює 800, а не дає 0.9·800 + 0.1·120
        costs.observeReserveLatency(Duration.ofMillis(60));
        assertThat(costs.latencyGainMs()).isEqualTo(60);
        costs.observeFraudLatency(Duration.ofMillis(220));             // далі - звичайна EWMA: 0.9·120 + 0.1·220 = 130
        assertThat(costs.compensationCostMs()).isCloseTo(60 + 130 + 20, within(1e-9)); // зняття ≈ резерв, доки не виміряне
    }

    @Test
    void coldStartCalibration_releaseLatencyFollowsTheReserve_untilACompensationIsObserved() {
        CostModel costs = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0, true), new SimpleMeterRegistry());
        costs.observeFraudLatency(Duration.ofMillis(100));
        costs.observeReserveLatency(Duration.ofMillis(50));
        assertThat(costs.compensationCostMs()).isEqualTo(50 + 100 + 20);

        costs.observeReleaseLatency(Duration.ofMillis(90));            // перша компенсація: власна оцінка зняття
        costs.observeReserveLatency(Duration.ofMillis(10));            // резерв далі на неї не впливає
        assertThat(costs.compensationCostMs()).isCloseTo(90 + 100 + 20, within(1e-9));

        costs.reset();                                                 // чистий старт - знову початкові значення
        assertThat(costs.compensationCostMs()).isEqualTo(700 + 800 + 20);
    }

    @Test
    void coldStartCalibration_makesTheRuleSpeculateFromTheFirstMeasurements() {
        // p = 2 %, λ = 0.2. Без калібрування: ΔL = min(0.9·800 + 0.1·100, 0.9·800 + 0.1·50) = 725, C_comp = 700 + 730 + 20
        // -> p* ≈ 0.1; з калібруванням: ΔL = 50, C_comp = 50 + 100 + 20 = 170 -> p* ≈ 0.06. Правило рішення те саме, змінюється
        // лише оцінка витрат: обидві дають спекуляцію при p = 2 %, але калібрована відповідає виміряним, а не початковим
        CostModel calibrated = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0, true), new SimpleMeterRegistry());
        CostModel prior = new CostModel(props(RassProperties.Mode.ADAPTIVE, 0.2, 0, false), new SimpleMeterRegistry());
        for (CostModel c : List.of(calibrated, prior)) {
            c.observeFraudLatency(Duration.ofMillis(100));
            c.observeReserveLatency(Duration.ofMillis(50));
        }
        assertThat(calibrated.compensationCostMs()).isEqualTo(170);
        assertThat(prior.compensationCostMs()).isCloseTo(700 + 730 + 20, within(1e-9));
        assertThat(calibrated.latencyGainMs()).isEqualTo(50);
        assertThat(prior.latencyGainMs()).isCloseTo(725, within(1e-9));
    }
}
