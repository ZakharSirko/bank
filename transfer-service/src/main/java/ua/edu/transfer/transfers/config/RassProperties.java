package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.math.BigDecimal;
import java.time.Duration;

/**
 * Settings of v3, the Risk-Adaptive Speculative Saga (saga.v3.*).
 *
 * @param mode           ADAPTIVE: decided by the model; ALWAYS_SPECULATIVE / ALWAYS_CONSERVATIVE: fixed policies (ablation)
 * @param exploration    how ADAPTIVE explores: THOMPSON applies the rule to p~ ~ Beta(alpha, beta) of the bucket (exploration
 *                       fades as the posterior concentrates); EPSILON applies it to p-hat and picks a random mode with
 *                       probability epsilon
 * @param lambda         lambda in "speculate if p-hat * C_comp &lt; lambda * dL": weight of the latency gain against the
 *                       compensation cost
 * @param epsilon        share of random decisions (epsilon exploration), so both modes keep getting observations
 * @param decay          gamma: forgetting factor of the posterior counters per update
 * @param priorAlpha     alpha0 of the prior Beta(alpha0, beta0): p-hat0 = alpha0 / (alpha0 + beta0)
 * @param priorBeta      beta0
 * @param ewmaWeight     weight of a new observation in the latency EWMAs (dL and C_comp)
 * @param initialFraudLatency     dL before the first measurements
 * @param initialReleaseLatency   compensation (reservation release) latency before the first measurements
 * @param initialReserveLatency   reserve latency before the first measurements (dL = min(fraud, reserve))
 * @param messageCost    "cost" of one extra Kafka message, in time units
 * @param wastedMessages extra messages of a wasted speculation (ReserveFunds, FundsReserved, ReleaseFunds, FundsReleased)
 * @param reviewHoldTimeout how long a speculative reservation is held while the transfer is in manual review
 * @param bucketSmall    amount bucket bounds in UAH (USD/EUR are converted with usdRate): &lt;small, &lt;medium, &lt;large, &gt;=large
 * @param coldStartCalibration cost-model cold start: the first measured value replaces the initial one (instead of being
 *                       blended in by the EWMA), and until the first compensation the release latency is estimated by the
 *                       reserve latency (same participant, same exchange); false keeps the configured initial values
 */
@ConfigurationProperties("saga.v3")
public record RassProperties(
        @DefaultValue("ADAPTIVE") Mode mode,
        @DefaultValue("0.2") double lambda,
        @DefaultValue("0.05") double epsilon,
        @DefaultValue("0.99") double decay,
        @DefaultValue("1") double priorAlpha,
        @DefaultValue("9") double priorBeta,
        @DefaultValue("0.1") double ewmaWeight,
        @DefaultValue("800ms") Duration initialFraudLatency,
        @DefaultValue("700ms") Duration initialReleaseLatency,
        @DefaultValue("800ms") Duration initialReserveLatency,
        @DefaultValue("5ms") Duration messageCost,
        @DefaultValue("4") int wastedMessages,
        @DefaultValue("24h") Duration reviewHoldTimeout,
        @DefaultValue("1000") BigDecimal bucketSmall,
        @DefaultValue("10000") BigDecimal bucketMedium,
        @DefaultValue("50000") BigDecimal bucketLarge,
        @DefaultValue("40") BigDecimal usdRate,
        @DefaultValue("THOMPSON") Exploration exploration,
        @DefaultValue("true") boolean coldStartCalibration
) {
    public enum Mode { ADAPTIVE, ALWAYS_SPECULATIVE, ALWAYS_CONSERVATIVE }

    public enum Exploration { THOMPSON, EPSILON }
}
