package ua.edu.transfer.transfers.saga;

import java.time.Duration;
import java.util.Arrays;

/**
 * Adaptive limit of sagas in flight (AIMD on the saga latency). Every adjustment compares the 90th percentile of the
 * sagas completed since the previous one with the target: above it the limit is cut (x decrease), at or below it the
 * limit grows (+ increase). Bounded by [floor, ceiling]. Without completions it stays where it is. Started at the
 * ceiling (the static limit). Thread-safe: completions come from listener threads, adjustments from the scheduler.
 * <p>
 * Effect: when the participants slow down (overload, a slow shard), fewer sagas are admitted, so the queues and the
 * latency of the admitted ones stay bounded instead of every transfer slowing down until the static limit is hit.
 */
final class AdaptiveLimit {

    private static final int WINDOW = 4096;

    private final int floor;
    private final int ceiling;
    private final long targetNanos;
    private final int increase;
    private final double decrease;
    private final long[] latencies = new long[WINDOW];
    private int samples;
    private int limit;

    AdaptiveLimit(int floor, int ceiling, Duration target, int increase, double decrease) {
        if (floor < 1 || ceiling < floor || increase < 1 || decrease <= 0 || decrease >= 1) {
            throw new IllegalArgumentException("Adaptive admission: need 1 <= floor <= ceiling, increase >= 1, 0 < decrease < 1");
        }
        this.floor = floor;
        this.ceiling = ceiling;
        this.targetNanos = target.toNanos();
        this.increase = increase;
        this.decrease = decrease;
        this.limit = ceiling;
    }

    /** A saga finished after this time (from creation to its final state). */
    synchronized void observe(Duration latency) {
        if (samples < WINDOW) {
            latencies[samples++] = latency.toNanos();
        } else {
            // a full window keeps a sample spread over it (overwrites a slot chosen by the running count)
            latencies[(int) (Integer.toUnsignedLong(samples++ * 0x9E3779B9) % WINDOW)] = latency.toNanos();
        }
    }

    /** Closes the window: the new limit. */
    synchronized int adjust() {
        int count = Math.min(samples, WINDOW);
        if (count > 0) {
            long[] window = Arrays.copyOf(latencies, count);
            Arrays.sort(window);
            long p90 = window[Math.min(count - 1, (int) Math.ceil(count * 0.9) - 1)];
            limit = p90 > targetNanos
                    ? Math.max(floor, (int) Math.floor(limit * decrease))
                    : Math.min(ceiling, limit + increase);
        }
        samples = 0;
        return limit;
    }

    synchronized int current() {
        return limit;
    }
}
