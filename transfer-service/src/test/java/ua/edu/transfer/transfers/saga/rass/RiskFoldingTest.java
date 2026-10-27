package ua.edu.transfer.transfers.saga.rass;

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/** Folding RiskEstimator observations in batches gives the same result as updating them one by one. */
class RiskFoldingTest {

    private static final double A0 = 1;
    private static final double B0 = 9;
    private static final double G = 0.99;

    @Test
    void foldedBatches_equalSequentialUpdates_forAnySplit() {
        Random random = new Random(42);
        for (int trial = 0; trial < 200; trial++) {
            double[] start = {A0 + random.nextDouble() * 50, B0 + random.nextDouble() * 200};
            int n = 1 + random.nextInt(400);
            boolean[] xs = new boolean[n];
            for (int i = 0; i < n; i++) {
                xs[i] = random.nextDouble() < 0.1;
            }
            // one by one: alpha <- alpha0 + gamma*(alpha - alpha0) + x, beta <- beta0 + gamma*(beta - beta0) + (1 - x)
            double a = start[0];
            double b = start[1];
            for (boolean x : xs) {
                a = A0 + G * (a - A0) + (x ? 1 : 0);
                b = B0 + G * (b - B0) + (x ? 0 : 1);
            }
            // in batches of random sizes, each folded separately, then the batches folded together
            RiskEstimator.Folded total = RiskEstimator.Folded.EMPTY;
            int i = 0;
            while (i < n) {
                int size = 1 + random.nextInt(50);
                RiskEstimator.Folded chunk = RiskEstimator.Folded.EMPTY;
                for (int j = i; j < Math.min(n, i + size); j++) {
                    chunk = chunk.add(xs[j], G);
                }
                total = total.then(chunk, G);
                i += size;
            }
            double[] folded = total.applyTo(start, A0, B0, G);

            assertThat(total.n()).isEqualTo(n);
            assertThat(folded[0]).isCloseTo(a, within(1e-9 * Math.max(1, a)));
            assertThat(folded[1]).isCloseTo(b, within(1e-9 * Math.max(1, b)));
        }
    }

    @Test
    void emptyFold_changesNothing() {
        double[] ab = RiskEstimator.Folded.EMPTY.applyTo(new double[]{3.5, 40}, A0, B0, G);
        assertThat(ab).containsExactly(3.5, 40.0);
    }
}
