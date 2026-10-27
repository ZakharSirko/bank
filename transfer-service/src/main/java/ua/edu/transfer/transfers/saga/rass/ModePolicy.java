package ua.edu.transfer.transfers.saga.rass;

import ua.edu.transfer.transfers.config.RassProperties;

import java.util.function.DoubleSupplier;
import java.util.random.RandomGenerator;

/**
 * The RASS decision rule (a pure function, deterministic for epsilon = 0):
 * <pre>
 *   speculate  &lt;=&gt;  p-hat * C_comp &lt; lambda * dL
 * </pre>
 * i.e. the expected cost of a wasted speculation is below the weighted latency gain. Switching threshold
 * p* = lambda * dL / C_comp. Exploration, so both modes keep getting observations:
 * <ul>
 *   <li>EPSILON: the rule on p-hat, and with probability epsilon a random decision (a constant exploration cost);</li>
 *   <li>THOMPSON: the rule on p~ ~ Beta(alpha, beta) of the bucket; the "wrong" mode is chosen with probability
 *       P(p~ on the other side of p*), which fades as the posterior concentrates and when p is far from the threshold.</li>
 * </ul>
 */
public final class ModePolicy {

    public static final String SPECULATIVE = "SPECULATIVE";
    public static final String CONSERVATIVE = "CONSERVATIVE";

    public record Decision(String mode, String reason) {
    }

    private ModePolicy() {
    }

    /** Thompson sampling: the decision rule on p~ drawn from the bucket's posterior Beta(alpha, beta). */
    public static Decision decideThompson(RassProperties.Mode mode, double alpha, double beta, double compensationCostMs,
                                          double latencyGainMs, double lambda, RandomGenerator rng) {
        switch (mode) {
            case ALWAYS_SPECULATIVE:
                return new Decision(SPECULATIVE, "FIXED_SPECULATIVE");
            case ALWAYS_CONSERVATIVE:
                return new Decision(CONSERVATIVE, "FIXED_CONSERVATIVE");
            default:
                break;
        }
        double sampled = sampleBeta(alpha, beta, rng);
        double expectedLoss = sampled * compensationCostMs;
        double gain = lambda * latencyGainMs;
        String detail = String.format(java.util.Locale.ROOT, "p~=%.3f pC=%.0f%s%.0f", sampled, expectedLoss,
                expectedLoss < gain ? "<" : ">=", gain);
        return new Decision(expectedLoss < gain ? SPECULATIVE : CONSERVATIVE, "THOMPSON " + detail);
    }

    /** Beta(a, b) as X / (X + Y), X ~ Gamma(a), Y ~ Gamma(b). */
    static double sampleBeta(double a, double b, RandomGenerator rng) {
        double x = sampleGamma(a, rng);
        double y = sampleGamma(b, rng);
        return x / (x + y);
    }

    /** Gamma(k, 1) by Marsaglia-Tsang; for k &lt; 1 via Gamma(k + 1) * U^(1/k). */
    static double sampleGamma(double k, RandomGenerator rng) {
        if (k < 1) {
            return sampleGamma(k + 1, rng) * Math.pow(rng.nextDouble(), 1 / k);
        }
        double d = k - 1.0 / 3;
        double c = 1 / Math.sqrt(9 * d);
        while (true) {
            double z = rng.nextGaussian();
            double v = 1 + c * z;
            if (v <= 0) {
                continue;
            }
            v = v * v * v;
            double u = rng.nextDouble();
            if (u < 1 - 0.0331 * z * z * z * z || Math.log(u) < 0.5 * z * z + d * (1 - v + Math.log(v))) {
                return d * v;
            }
        }
    }

    public static Decision decide(RassProperties.Mode mode, double p, double compensationCostMs, double latencyGainMs,
                                  double lambda, double epsilon, DoubleSupplier random) {
        switch (mode) {
            case ALWAYS_SPECULATIVE:
                return new Decision(SPECULATIVE, "FIXED_SPECULATIVE");
            case ALWAYS_CONSERVATIVE:
                return new Decision(CONSERVATIVE, "FIXED_CONSERVATIVE");
            default:
                break;
        }
        if (epsilon > 0 && random.getAsDouble() < epsilon) {
            return new Decision(random.getAsDouble() < 0.5 ? SPECULATIVE : CONSERVATIVE, "EXPLORATION");
        }
        double expectedLoss = p * compensationCostMs;
        double gain = lambda * latencyGainMs;
        String detail = String.format(java.util.Locale.ROOT, "pC=%.0f%s%.0f", expectedLoss,
                expectedLoss < gain ? "<" : ">=", gain);
        return expectedLoss < gain ? new Decision(SPECULATIVE, "RULE " + detail) : new Decision(CONSERVATIVE, "RULE " + detail);
    }
}
