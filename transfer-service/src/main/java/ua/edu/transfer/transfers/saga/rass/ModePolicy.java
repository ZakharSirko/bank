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

    /** Beta(alpha, beta) as X / (X + Y), X ~ Gamma(alpha), Y ~ Gamma(beta). */
    static double sampleBeta(double alpha, double beta, RandomGenerator rng) {
        double alphaDraw = sampleGamma(alpha, rng);
        double betaDraw = sampleGamma(beta, rng);
        return alphaDraw / (alphaDraw + betaDraw);
    }

    /** Gamma(shape, 1) by Marsaglia-Tsang (d = shiftedShape, c = spread); for shape &lt; 1 via Gamma(shape + 1) * U^(1/shape). */
    static double sampleGamma(double shape, RandomGenerator rng) {
        if (shape < 1) {
            return sampleGamma(shape + 1, rng) * Math.pow(rng.nextDouble(), 1 / shape);
        }
        double shiftedShape = shape - 1.0 / 3;
        double spread = 1 / Math.sqrt(9 * shiftedShape);
        while (true) {
            double normal = rng.nextGaussian();
            double candidate = 1 + spread * normal;
            if (candidate <= 0) {
                continue;
            }
            candidate = candidate * candidate * candidate;
            double uniform = rng.nextDouble();
            if (uniform < 1 - 0.0331 * normal * normal * normal * normal
                    || Math.log(uniform) < 0.5 * normal * normal + shiftedShape * (1 - candidate + Math.log(candidate))) {
                return shiftedShape * candidate;
            }
        }
    }

    public static Decision decide(RassProperties.Mode mode, double riskEstimate, double compensationCostMs, double latencyGainMs,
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
        double expectedLoss = riskEstimate * compensationCostMs;
        double gain = lambda * latencyGainMs;
        String detail = String.format(java.util.Locale.ROOT, "pC=%.0f%s%.0f", expectedLoss,
                expectedLoss < gain ? "<" : ">=", gain);
        return expectedLoss < gain ? new Decision(SPECULATIVE, "RULE " + detail) : new Decision(CONSERVATIVE, "RULE " + detail);
    }
}
