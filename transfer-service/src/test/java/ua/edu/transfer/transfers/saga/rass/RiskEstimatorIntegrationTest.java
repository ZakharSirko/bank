package ua.edu.transfer.transfers.saga.rass;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import ua.edu.transfer.transfers.config.RassProperties;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Batched risk statistics on real PostgreSQL: exact values, concurrent observations during writes, other instances'
 * contributions, database failure. The scheduler also writes every 200 ms; the tests do not depend on it (writes are exact).
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class RiskEstimatorIntegrationTest {

    private static final double GAMMA = 0.99;

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    RiskEstimator risk;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    PlatformTransactionManager transactionManager;
    @Autowired
    RassProperties props;

    @BeforeEach
    void clean() {
        risk.reset();                                   // nothing from the previous test gets written after TRUNCATE
        jdbc.execute("TRUNCATE saga_risk_stats");
        risk.reset();                                   // and the in-memory model keeps no rows from before TRUNCATE
    }

    @AfterEach
    void restoreTable() {
        jdbc.execute("DO $$ BEGIN IF to_regclass('saga_risk_stats_off') IS NOT NULL THEN "
                + "ALTER TABLE saga_risk_stats_off RENAME TO saga_risk_stats; END IF; END $$");
    }

    private Map<String, Object> row(String bucket) {
        return jdbc.queryForMap("SELECT alpha, beta, observations FROM saga_risk_stats WHERE bucket = ?", bucket);
    }

    @Test
    void observations_areVisibleImmediately_andFlushWritesTheSameValues() {
        risk.observe("lt1k|new", true);
        risk.observe("lt1k|new", true);
        risk.observe("lt1k|new", false);
        // from the prior (1, 9), like three single updates: alpha = 1 + 0.99*(1 + 0.99*1) = 2.9701, beta = 9 + 1 = 10
        double inMemory = risk.estimate("lt1k|new");
        assertThat(inMemory).isCloseTo(2.9701 / 12.9701, within(1e-9));

        risk.flush();
        Map<String, Object> row = row("lt1k|new");
        assertThat((Double) row.get("alpha")).isCloseTo(2.9701, within(1e-9));
        assertThat((Double) row.get("beta")).isCloseTo(10.0, within(1e-9));
        assertThat(row.get("observations")).isEqualTo(3L);
        assertThat(risk.estimate("lt1k|new")).isCloseTo(inMemory, within(1e-12));
    }

    @Test
    void concurrentObservations_duringFlushes_areAllCountedExactlyOnce() throws Exception {
        int threads = 8;
        int perThread = 500;
        AtomicBoolean stop = new AtomicBoolean();
        CompletableFuture<Void> flusher = CompletableFuture.runAsync(() -> {
            while (!stop.get()) {
                risk.flush();
            }
        });
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Void>> observers = new ArrayList<>();
        for (int thread = 0; thread < threads; thread++) {
            observers.add(CompletableFuture.runAsync(() -> {
                try {
                    start.await();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                for (int index = 0; index < perThread; index++) {
                    risk.observe("1k-10k|known", true);
                    risk.estimate("1k-10k|known");       // decisions read concurrently with the writes
                }
            }));
        }
        start.countDown();
        for (CompletableFuture<Void> observer : observers) {
            observer.get(60, TimeUnit.SECONDS);
        }
        stop.set(true);
        flusher.get(30, TimeUnit.SECONDS);
        risk.flush();

        // all x = 1, so order does not matter: alpha = alpha0 + sum gamma^k (k = 0..n-1) = 1 + (1 - gamma^n)/(1 - gamma), beta = beta0
        long expected = (long) threads * perThread;
        double alpha = 1 + (1 - Math.pow(GAMMA, expected)) / (1 - GAMMA);
        Map<String, Object> row = row("1k-10k|known");
        assertThat(row.get("observations")).isEqualTo(expected);
        assertThat((Double) row.get("alpha")).isCloseTo(alpha, within(1e-9));
        assertThat((Double) row.get("beta")).isCloseTo(9.0, within(1e-9));
        assertThat(risk.posterior("1k-10k|known")[0]).isCloseTo(alpha, within(1e-9));
    }

    @Test
    void contributionsOfOtherInstances_appearAfterTheNextFlush() {
        assertThat(risk.estimate("ge50k|known")).isCloseTo(0.1, within(1e-12));
        // another instance wrote (5, 5); the own observation is applied on top of it
        jdbc.update("INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES ('ge50k|known', 5, 5, 40, now())");
        risk.observe("ge50k|known", false);

        risk.flush();
        assertThat(risk.posterior("ge50k|known")).containsExactly(new double[]{1 + GAMMA * 4, 9 + GAMMA * (5 - 9) + 1}, within(1e-9));
        assertThat(row("ge50k|known").get("observations")).isEqualTo(41L);
    }

    /**
     * Two instances of transfer-service share the bucket rows (thesis 2.3): writing concurrently, they count every
     * observation exactly once, and after its next write each instance's model includes the other's observations.
     */
    @Test
    void twoInstances_writingConcurrently_countEveryObservationOnce_andSeeEachOther() throws Exception {
        RiskEstimator other = new RiskEstimator(jdbc, transactionManager, props, new SimpleMeterRegistry());
        String bucket = "lt1k|known";
        int perInstance = 2000;
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Void>> instances = new ArrayList<>();
        for (RiskEstimator instance : List.of(risk, other)) {
            instances.add(CompletableFuture.runAsync(() -> {
                try {
                    start.await();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
                for (int index = 1; index <= perInstance; index++) {
                    instance.observe(bucket, true);
                    if (index % 50 == 0) {
                        instance.flush();
                    }
                }
                instance.flush();
            }));
        }
        start.countDown();
        for (CompletableFuture<Void> instance : instances) {
            instance.get(60, TimeUnit.SECONDS);
        }

        long expected = 2L * perInstance;
        double alpha = 1 + (1 - Math.pow(GAMMA, expected)) / (1 - GAMMA);           // all x = 1: order does not matter
        Map<String, Object> row = row(bucket);
        assertThat(row.get("observations")).isEqualTo(expected);
        assertThat((Double) row.get("alpha")).isCloseTo(alpha, within(1e-9));
        assertThat((Double) row.get("beta")).isCloseTo(9.0, within(1e-9));

        // each instance re-reads the shared row after its own next write
        double after = 1 + GAMMA * (alpha - 1) + 1;
        risk.observe(bucket, true);
        risk.flush();
        assertThat(risk.posterior(bucket)[0]).isCloseTo(after, within(1e-9));
        double afterBoth = 1 + GAMMA * (after - 1) + 1;
        other.observe(bucket, true);
        other.flush();
        assertThat(other.posterior(bucket)[0]).isCloseTo(afterBoth, within(1e-9));
        assertThat(row(bucket).get("observations")).isEqualTo(expected + 2);
    }

    @Test
    void databaseFailure_keepsTheObservations_andTheNextFlushWritesThemInOrder() {
        risk.observe("10k-50k|new", true);
        risk.flush();                                     // α = 2, β = 9
        jdbc.execute("ALTER TABLE saga_risk_stats RENAME TO saga_risk_stats_off");
        risk.observe("10k-50k|new", false);
        risk.observe("10k-50k|new", true);
        risk.flush();                                     // no table: the batch stays in memory
        // from (2, 9): x = 0 -> (1 + 0.99*1, 9 + 1) = (1.99, 10); x = 1 -> (1 + 0.99*0.99 + 1, 9 + 0.99*1) = (2.9801, 9.99)
        double[] expected = {1 + GAMMA * GAMMA + 1, 9 + GAMMA * 1};
        assertThat(risk.posterior("10k-50k|new")).containsExactly(expected, within(1e-9));

        jdbc.execute("ALTER TABLE saga_risk_stats_off RENAME TO saga_risk_stats");
        risk.flush();
        Map<String, Object> row = row("10k-50k|new");
        assertThat((Double) row.get("alpha")).isCloseTo(expected[0], within(1e-9));
        assertThat((Double) row.get("beta")).isCloseTo(expected[1], within(1e-9));
        assertThat(row.get("observations")).isEqualTo(3L);
    }
}
