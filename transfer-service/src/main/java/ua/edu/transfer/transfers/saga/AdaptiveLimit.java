package ua.edu.transfer.transfers.saga;

import java.time.Duration;
import java.util.Arrays;
import java.util.function.LongSupplier;

/**
 * Adaptive limit of sagas in flight (AIMD on the saga latency), bounded by [floor, ceiling] and started at the ceiling
 * (the static limit). Thread-safe: completions come from listener threads, adjustments from the scheduler.
 * <ul>
 *   <li>a window closes at most once per target latency (a limit change shows in the latency only after about one
 *       saga), and only with enough samples: at least {@link #MIN_SAMPLES}, or any after {@link #STALE_WINDOWS} intervals;</li>
 *   <li>its 90th percentile above the target cuts the limit (x decrease, 0.9 by default: a gentle step, as a cut is
 *       repeated every interval while the latency stays high);</li>
 *   <li>at or below the target the limit grows in proportion to the limit and to the headroom left
 *       (limit x increase-ratio x (1 - p90 / target), at least 1): fast growth far below the target, a crawl near it;</li>
 *   <li>warm-up: the completions of the first warm-up period (counted from the first completion: cold JIT, empty caches,
 *       pool growth) only fill and discard windows; the first adjustment is made on a window after it;</li>
 *   <li>without completions the limit stays where it is.</li>
 * </ul>
 * Effect: when the participants slow down (overload, a slow shard), fewer sagas are admitted, so the queues and the
 * latency of the admitted ones stay bounded instead of every transfer slowing down until the static limit is hit.
 */
final class AdaptiveLimit {

    static final int MIN_SAMPLES = 10;
    static final int STALE_WINDOWS = 4;
    private static final int WINDOW = 4096;
    private static final long NONE = Long.MIN_VALUE;

    private final int floor;
    private final int ceiling;
    private final long targetNanos;
    private final double increaseRatio;
    private final double decrease;
    private final long warmupNanos;
    private final LongSupplier clock;
    private final long[] latencies = new long[WINDOW];
    private int samples;
    private int limit;
    private long firstCompletion = NONE;
    private long windowStart = NONE;

    AdaptiveLimit(int floor, int ceiling, Duration target, double increaseRatio, double decrease, Duration warmup) {
        this(floor, ceiling, target, increaseRatio, decrease, warmup, System::nanoTime);
    }

    AdaptiveLimit(int floor, int ceiling, Duration target, double increaseRatio, double decrease, Duration warmup,
                  LongSupplier clock) {
        if (floor < 1 || ceiling < floor || increaseRatio <= 0 || increaseRatio > 1 || decrease <= 0 || decrease >= 1
                || target.isNegative() || target.isZero() || warmup.isNegative()) {
            throw new IllegalArgumentException("Adaptive admission: need 1 <= floor <= ceiling, 0 < increase-ratio <= 1, "
                    + "0 < decrease < 1, target-latency > 0, warm-up >= 0");
        }
        this.floor = floor;
        this.ceiling = ceiling;
        this.targetNanos = target.toNanos();
        this.increaseRatio = increaseRatio;
        this.decrease = decrease;
        this.warmupNanos = warmup.toNanos();
        this.clock = clock;
        this.limit = ceiling;
    }

    /** A saga finished after this time (from creation to its final state). */
    synchronized void observe(Duration latency) {
        if (firstCompletion == NONE) {
            firstCompletion = clock.getAsLong();
            windowStart = firstCompletion;
        }
        if (samples < WINDOW) {
            latencies[samples++] = latency.toNanos();
        } else {
            // a full window keeps a sample spread over it (overwrites a slot chosen by the running count)
            latencies[(int) (Integer.toUnsignedLong(samples++ * 0x9E3779B9) % WINDOW)] = latency.toNanos();
        }
    }

    /** Called on every backlog refresh; closes the window when it is due (see the class comment). The current limit. */
    synchronized int adjust() {
        if (firstCompletion == NONE) {
            return limit;
        }
        long now = clock.getAsLong();
        long elapsed = now - windowStart;
        if (now - firstCompletion < warmupNanos) {
            if (elapsed >= targetNanos) {
                restart(now); // warm-up latencies say nothing about the steady state
            }
            return limit;
        }
        int count = Math.min(samples, WINDOW);
        boolean due = elapsed >= targetNanos && count >= MIN_SAMPLES
                || elapsed >= STALE_WINDOWS * targetNanos && count > 0;
        if (!due) {
            return limit;
        }
        long[] window = Arrays.copyOf(latencies, count);
        Arrays.sort(window);
        long p90 = window[Math.min(count - 1, (int) Math.ceil(count * 0.9) - 1)];
        if (p90 > targetNanos) {
            limit = Math.max(floor, (int) Math.floor(limit * decrease));
        } else {
            double headroom = 1.0 - (double) p90 / targetNanos;
            int step = Math.max(1, (int) Math.round(limit * increaseRatio * headroom));
            limit = (int) Math.min(ceiling, (long) limit + step);
        }
        restart(now);
        return limit;
    }

    private void restart(long now) {
        samples = 0;
        windowStart = now;
    }

    synchronized int current() {
        return limit;
    }
}
