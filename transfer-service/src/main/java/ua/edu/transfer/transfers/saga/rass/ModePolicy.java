package ua.edu.transfer.transfers.saga.rass;

import ua.edu.transfer.transfers.config.RassProperties;

import java.util.function.DoubleSupplier;

/**
 * Правило рішення RASS (чиста функція, детермінована при ε = 0):
 * <pre>
 *   спекулювати  ⇔  p̂ · C_comp &lt; λ · ΔL
 * </pre>
 * очікувана вартість марної спекуляції менша за зважений виграш у затримці. Поріг перемикання p* = λ·ΔL / C_comp.
 * З імовірністю ε рішення випадкове (дослідження), щоб обидва режими отримували спостереження.
 */
public final class ModePolicy {

    public static final String SPECULATIVE = "SPECULATIVE";
    public static final String CONSERVATIVE = "CONSERVATIVE";

    public record Decision(String mode, String reason) {
    }

    private ModePolicy() {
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
