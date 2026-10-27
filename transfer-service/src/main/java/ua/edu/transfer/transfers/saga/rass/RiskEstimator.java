package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.transfers.config.RassProperties;
import ua.edu.transfer.transfers.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Online estimate of the saga failure risk at the "fraud / funds" step: Beta-Bernoulli per feature bucket.
 * <p>
 * Bucket = amount (4 ranges) x whether the beneficiary is known to the initiator (2): features available locally,
 * before calling any other service. Posterior Beta(alpha, beta), estimate p-hat = alpha / (alpha + beta), prior
 * Beta(alpha0, beta0) (default Beta(1, 9), p-hat0 = 0.1). After each v3 transfer with a known outcome (x = 1: fraud
 * refusal or review, or insufficient funds; x = 0: success):
 * <pre>
 *   alpha &lt;- alpha0 + gamma * (alpha - alpha0) + x,    beta &lt;- beta0 + gamma * (beta - beta0) + (1 - x)
 * </pre>
 * i.e. accumulated evidence decays with factor gamma (exponential forgetting, adapts to drift) while the prior stays
 * the base. Effective memory is about 1 / (1 - gamma) observations (gamma = 0.99 -> ~100). The counters live in
 * saga_risk_stats (shared by all instances).
 * <p>
 * <b>Batched writes.</b> A bucket row is shared by all its transfers: one UPSERT per transfer queued every saga
 * completion on one row (the lock is held until the commit and its WAL fsync), which capped v3 throughput. So
 * observations accumulate in memory and every saga.v3.stats-flush-ms are written with one UPSERT per bucket. The folding
 * is exact: n consecutive updates give
 * <pre>
 *   alpha_n = alpha0 + gamma^n * (alpha_0 - alpha0) + S_a,   S_a = sum_{k=1..n} gamma^(n-k) * x_k   (S_a &lt;- gamma * S_a + x per observation)
 * </pre>
 * and the same for beta with (1 - x). So an UPSERT of (n, S_a, S_b) equals n single updates in the same order. Two
 * consecutive batches fold too: (n1, S1) then (n2, S2) = (n1 + n2, gamma^n2 * S1 + S2).
 * <p>
 * Decisions read the in-memory model: the last row read (refreshed after every write, so other instances' contributions
 * show up) plus the batch being written plus the local observations not written yet. An instance sees its own
 * observations at once and others' within one write interval. If the database is down, the batch goes back to the queue.
 * If the instance dies, the last interval's observations are lost: that only affects the risk estimate, never money or
 * saga state.
 */
@Component
public class RiskEstimator {

    private static final Logger log = LoggerFactory.getLogger(RiskEstimator.class);
    private static final List<String> AMOUNT_BUCKETS = List.of("lt1k", "1k-10k", "10k-50k", "ge50k");
    private static final Duration SHUTDOWN_FLUSH_TIMEOUT = Duration.ofSeconds(5);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RassProperties props;
    private final Map<String, Double> lastEstimate = new ConcurrentHashMap<>();
    private final Map<String, BucketState> buckets = new ConcurrentHashMap<>();
    /** Writes go one at a time: each bucket has at most one batch in flight. */
    private final ReentrantLock flushLock = new ReentrantLock();

    public RiskEstimator(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, RassProperties props,
                         MeterRegistry registry) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
        this.props = props;
        for (String amount : AMOUNT_BUCKETS) {
            for (String recipient : List.of("known", "new")) {
                String bucket = amount + "|" + recipient;
                lastEstimate.put(bucket, prior());
                Gauge.builder("bank.rass.risk.estimate", lastEstimate, estimates -> estimates.getOrDefault(bucket, prior()))
                        .description("v3: current risk estimate p̂ of a feature bucket")
                        .tag("bucket", bucket).register(registry);
            }
        }
    }

    /** count (n) folded observations: S_a = sum gamma^(n-k) * x_k, S_b = sum gamma^(n-k) * (1 - x_k). */
    record Folded(long count, double sAlpha, double sBeta) {

        static final Folded EMPTY = new Folded(0, 0, 0);

        Folded add(boolean failure, double decay) {
            double outcome = failure ? 1 : 0;
            return new Folded(count + 1, decay * sAlpha + outcome, decay * sBeta + (1 - outcome));
        }

        /** These observations first, then later. */
        Folded then(Folded later, double decay) {
            double decayFactor = Math.pow(decay, later.count);
            return new Folded(count + later.count, decayFactor * sAlpha + later.sAlpha, decayFactor * sBeta + later.sBeta);
        }

        /** Posterior {alpha, beta} after these observations, starting from state ab. */
        double[] applyTo(double[] ab, double priorAlpha, double priorBeta, double decay) {
            double decayFactor = Math.pow(decay, count);
            return new double[]{priorAlpha + decayFactor * (ab[0] - priorAlpha) + sAlpha,
                    priorBeta + decayFactor * (ab[1] - priorBeta) + sBeta};
        }
    }

    /** In-memory state of a bucket; fields change only under this object's monitor. */
    private static final class BucketState {
        double[] stored;                    // last row read from saga_risk_stats (null: not read yet)
        Folded inFlight = Folded.EMPTY;     // batch being written right now
        Folded pending = Folded.EMPTY;      // observations not written yet
    }

    public double prior() {
        return props.priorAlpha() / (props.priorAlpha() + props.priorBeta());
    }

    /** Feature bucket: amount range (in UAH equivalent) and whether the beneficiary is known. */
    public String bucket(BigDecimal amount, CurrencyCode currency, boolean knownRecipient) {
        BigDecimal uah = currency == CurrencyCode.UAH ? amount : amount.multiply(props.usdRate());
        String amountRange = uah.compareTo(props.bucketSmall()) < 0 ? "lt1k"
                : uah.compareTo(props.bucketMedium()) < 0 ? "1k-10k"
                : uah.compareTo(props.bucketLarge()) < 0 ? "10k-50k" : "ge50k";
        return amountRange + "|" + (knownRecipient ? "known" : "new");
    }

    public double estimate(String bucket) {
        double[] ab = posterior(bucket);
        return ab[0] / (ab[0] + ab[1]);
    }

    /** Posterior {alpha, beta} of the bucket including observations not written yet; updates the p-hat gauge. */
    public double[] posterior(String bucket) {
        BucketState bucketState = state(bucket);
        double[] ab;
        synchronized (bucketState) {
            if (bucketState.stored == null) {
                bucketState.stored = read(bucket);
            }
            ab = current(bucketState);
        }
        lastEstimate.put(bucket, ab[0] / (ab[0] + ab[1]));
        return ab;
    }

    /**
     * The observation counts after the saga step's transaction commits (exactly once per committed step; nothing if it
     * rolls back), or at once outside a transaction. Memory only: the consumer thread never waits for the database.
     *
     * @param failure true: x = 1 (fraud refusal/review or insufficient funds), false: x = 0 (success)
     */
    public void observe(String bucket, boolean failure) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    record(bucket, failure);
                }
            });
        } else {
            record(bucket, failure);
        }
    }

    private void record(String bucket, boolean failure) {
        BucketState bucketState = state(bucket);
        synchronized (bucketState) {
            bucketState.pending = bucketState.pending.add(failure, props.decay());
            if (bucketState.stored != null) {
                double[] ab = current(bucketState);
                lastEstimate.put(bucket, ab[0] / (ab[0] + ab[1]));
            }
        }
    }

    /**
     * Writes the accumulated observations: one UPSERT per bucket in one transaction, buckets in a stable order (no deadlocks
     * between instances), then re-reads all rows so other instances' contributions reach the model.
     */
    @Scheduled(fixedDelayString = "${saga.v3.stats-flush-ms:200}")
    public void flush() {
        flushLock.lock();
        try {
            Map<String, Folded> batch = new TreeMap<>();
            for (Map.Entry<String, BucketState> entry : buckets.entrySet()) {
                BucketState bucketState = entry.getValue();
                synchronized (bucketState) {
                    if (bucketState.pending.count() > 0) {
                        if (bucketState.stored == null) {
                            // the state before the batch: otherwise a read after its commit would count it twice (in the row and in flight)
                            try {
                                bucketState.stored = read(entry.getKey());
                            } catch (RuntimeException ex) {
                                continue;                       // database unavailable: the bucket stays queued
                            }
                        }
                        bucketState.inFlight = bucketState.pending;
                        bucketState.pending = Folded.EMPTY;
                        batch.put(entry.getKey(), bucketState.inFlight);
                    }
                }
            }
            if (!batch.isEmpty()) {
                try {
                    tx.executeWithoutResult(status -> batch.forEach(this::upsert));
                } catch (RuntimeException ex) {
                    log.warn("Risk stats not flushed ({} buckets), will retry: {}", batch.size(), ex.toString());
                    for (String bucket : batch.keySet()) {
                        BucketState bucketState = buckets.get(bucket);
                        synchronized (bucketState) {
                            bucketState.pending = bucketState.inFlight.then(bucketState.pending,
                                    props.decay());   // back to the queue, order kept
                            bucketState.inFlight = Folded.EMPTY;
                        }
                    }
                    return;
                }
            }
            refresh(batch);
        } finally {
            flushLock.unlock();
        }
    }

    private void refresh(Map<String, Folded> written) {
        Map<String, double[]> rows = new HashMap<>();
        try {
            jdbc.query("SELECT bucket, alpha, beta FROM saga_risk_stats",
                    rs -> { rows.put(rs.getString(1), new double[]{rs.getDouble(2), rs.getDouble(3)}); });
        } catch (RuntimeException ex) {
            // written but not re-read: the next read of the bucket takes the row from the database (already with this batch)
            for (String bucket : written.keySet()) {
                BucketState bucketState = buckets.get(bucket);
                synchronized (bucketState) {
                    bucketState.stored = null;
                    bucketState.inFlight = Folded.EMPTY;
                }
            }
            return;
        }
        for (Map.Entry<String, BucketState> entry : buckets.entrySet()) {
            BucketState bucketState = entry.getValue();
            synchronized (bucketState) {
                bucketState.stored = rows.getOrDefault(entry.getKey(), priorParams());
                bucketState.inFlight = Folded.EMPTY;
                double[] ab = current(bucketState);
                lastEstimate.put(entry.getKey(), ab[0] / (ab[0] + ab[1]));
            }
        }
    }

    private void upsert(String bucket, Folded folded) {
        double a0 = props.priorAlpha();
        double b0 = props.priorBeta();
        double decayFactor = Math.pow(props.decay(), folded.count());
        jdbc.update("""
                INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES (?, ?, ?, ?, now())
                ON CONFLICT (bucket) DO UPDATE SET
                    alpha = ? + ? * (saga_risk_stats.alpha - ?) + ?,
                    beta = ? + ? * (saga_risk_stats.beta - ?) + ?,
                    observations = saga_risk_stats.observations + ?,
                    updated_at = now()
                """, bucket, a0 + folded.sAlpha(), b0 + folded.sBeta(), folded.count(),
                a0, decayFactor, a0, folded.sAlpha(), b0, decayFactor, b0, folded.sBeta(), folded.count());
    }

    /**
     * On shutdown, write what has accumulated, but for no longer than SHUTDOWN_FLUSH_TIMEOUT: if the database is already gone,
     * waiting for a pooled connection (up to 30 s) must not hold up the shutdown. Whatever is not written is lost (see above).
     */
    @PreDestroy
    void flushOnShutdown() {
        boolean pending = buckets.values().stream().anyMatch(bucketState -> {
            synchronized (bucketState) {
                return bucketState.pending.count() > 0;
            }
        });
        if (!pending) {
            return;
        }
        Thread writer = new Thread(this::flush, "risk-stats-shutdown-flush");
        writer.setDaemon(true);
        writer.start();
        try {
            writer.join(SHUTDOWN_FLUSH_TIMEOUT.toMillis());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        if (writer.isAlive()) {
            log.warn("Risk stats not flushed within {} on shutdown", SHUTDOWN_FLUSH_TIMEOUT);
        }
    }

    /**
     * For tests: forget the in-memory state (unwritten observations are dropped); the next read comes from the database.
     */
    public void reset() {
        flushLock.lock();
        try {
            buckets.clear();
        } finally {
            flushLock.unlock();
        }
    }

    private BucketState state(String bucket) {
        return buckets.computeIfAbsent(bucket, bucketKey -> new BucketState());
    }

    /** stored, then the batch in flight, then the unwritten ones; call under the monitor of bucketState. */
    private double[] current(BucketState bucketState) {
        return bucketState.inFlight.then(bucketState.pending, props.decay())
                .applyTo(bucketState.stored, props.priorAlpha(), props.priorBeta(), props.decay());
    }

    private double[] read(String bucket) {
        List<double[]> rows = jdbc.query("SELECT alpha, beta FROM saga_risk_stats WHERE bucket = ?",
                (rs, rowNum) -> new double[]{rs.getDouble(1), rs.getDouble(2)}, bucket);
        return rows.isEmpty() ? priorParams() : rows.get(0);
    }

    private double[] priorParams() {
        return new double[]{props.priorAlpha(), props.priorBeta()};
    }
}
