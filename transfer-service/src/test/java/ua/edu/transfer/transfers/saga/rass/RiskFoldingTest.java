package ua.edu.transfer.transfers.saga.rass;

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/** Folding RiskEstimator observations in batches gives the same result as updating them one by one. */
class RiskFoldingTest {

    private static final double A0 = 1;
    private static final double B0 = 9;
    private static final double GAMMA = 0.99;

    @Test
    void foldedBatches_equalSequentialUpdates_forAnySplit() {
        Random random = new Random(42);
        for (int trial = 0; trial < 200; trial++) {
            double[] start = {A0 + random.nextDouble() * 50, B0 + random.nextDouble() * 200};
            int count = 1 + random.nextInt(400);
            boolean[] xs = new boolean[count];
            for (int index = 0; index < count; index++) {
                xs[index] = random.nextDouble() < 0.1;
            }
            // one by one: alpha <- alpha0 + gamma*(alpha - alpha0) + x, beta <- beta0 + gamma*(beta - beta0) + (1 - x)
            double alpha = start[0];
            double beta = start[1];
            for (boolean failure : xs) {
                alpha = A0 + GAMMA * (alpha - A0) + (failure ? 1 : 0);
                beta = B0 + GAMMA * (beta - B0) + (failure ? 0 : 1);
            }
            // in batches of random sizes, each folded separately, then the batches folded together
            RiskEstimator.Folded total = RiskEstimator.Folded.EMPTY;
            int offset = 0;
            while (offset < count) {
                int size = 1 + random.nextInt(50);
                RiskEstimator.Folded chunk = RiskEstimator.Folded.EMPTY;
                for (int index = offset; index < Math.min(count, offset + size); index++) {
                    chunk = chunk.add(xs[index], GAMMA);
                }
                total = total.then(chunk, GAMMA);
                offset += size;
            }
            double[] folded = total.applyTo(start, A0, B0, GAMMA);

            assertThat(total.count()).isEqualTo(count);
            assertThat(folded[0]).isCloseTo(alpha, within(1e-9 * Math.max(1, alpha)));
            assertThat(folded[1]).isCloseTo(beta, within(1e-9 * Math.max(1, beta)));
        }
    }

    @Test
    void emptyFold_changesNothing() {
        double[] ab = RiskEstimator.Folded.EMPTY.applyTo(new double[]{3.5, 40}, A0, B0, GAMMA);
        assertThat(ab).containsExactly(3.5, 40.0);
    }
}
