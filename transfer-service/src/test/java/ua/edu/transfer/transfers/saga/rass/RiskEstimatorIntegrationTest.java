package ua.edu.transfer.transfers.saga.rass;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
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
 * Пакетний запис статистики ризику на справжньому PostgreSQL: точні значення, паралельні спостереження під час записів,
 * внески інших інстансів, збій БД. Планувальник теж записує раз на 200 мс - тести від нього не залежать (запис точний).
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class RiskEstimatorIntegrationTest {

    private static final double G = 0.99;

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    RiskEstimator risk;
    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void clean() {
        risk.reset();                                   // нічого з попереднього тесту не запишеться після TRUNCATE
        jdbc.execute("TRUNCATE saga_risk_stats");
        risk.reset();                                   // і модель у пам'яті не тримає рядків до TRUNCATE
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
        // з апріорного (1, 9), як три окремі оновлення: α = 1 + 0.99·(1 + 0.99·1) = 2.9701, β = 9 + 1 = 10
        double inMemory = risk.estimate("lt1k|new");
        assertThat(inMemory).isCloseTo(2.9701 / 12.9701, within(1e-9));

        risk.flush();
        Map<String, Object> r = row("lt1k|new");
        assertThat((Double) r.get("alpha")).isCloseTo(2.9701, within(1e-9));
        assertThat((Double) r.get("beta")).isCloseTo(10.0, within(1e-9));
        assertThat(r.get("observations")).isEqualTo(3L);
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
        for (int t = 0; t < threads; t++) {
            observers.add(CompletableFuture.runAsync(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                for (int i = 0; i < perThread; i++) {
                    risk.observe("1k-10k|known", true);
                    risk.estimate("1k-10k|known");       // читання рішень паралельно із записами
                }
            }));
        }
        start.countDown();
        for (CompletableFuture<Void> o : observers) {
            o.get(60, TimeUnit.SECONDS);
        }
        stop.set(true);
        flusher.get(30, TimeUnit.SECONDS);
        risk.flush();

        // усі x = 1, тож порядок не важить: α = α0 + Σ γ^k (k = 0..n-1) = 1 + (1 − γⁿ)/(1 − γ), β = β0
        long n = (long) threads * perThread;
        double alpha = 1 + (1 - Math.pow(G, n)) / (1 - G);
        Map<String, Object> r = row("1k-10k|known");
        assertThat(r.get("observations")).isEqualTo(n);
        assertThat((Double) r.get("alpha")).isCloseTo(alpha, within(1e-9));
        assertThat((Double) r.get("beta")).isCloseTo(9.0, within(1e-9));
        assertThat(risk.posterior("1k-10k|known")[0]).isCloseTo(alpha, within(1e-9));
    }

    @Test
    void contributionsOfOtherInstances_appearAfterTheNextFlush() {
        assertThat(risk.estimate("ge50k|known")).isCloseTo(0.1, within(1e-12));
        // інший інстанс записав (5, 5); власне спостереження застосовується поверх нього
        jdbc.update("INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES ('ge50k|known', 5, 5, 40, now())");
        risk.observe("ge50k|known", false);

        risk.flush();
        assertThat(risk.posterior("ge50k|known")).containsExactly(new double[]{1 + G * 4, 9 + G * (5 - 9) + 1}, within(1e-9));
        assertThat(row("ge50k|known").get("observations")).isEqualTo(41L);
    }

    @Test
    void databaseFailure_keepsTheObservations_andTheNextFlushWritesThemInOrder() {
        risk.observe("10k-50k|new", true);
        risk.flush();                                     // α = 2, β = 9
        jdbc.execute("ALTER TABLE saga_risk_stats RENAME TO saga_risk_stats_off");
        risk.observe("10k-50k|new", false);
        risk.observe("10k-50k|new", true);
        risk.flush();                                     // таблиці немає - пачка лишається в пам'яті
        // з (2, 9): x = 0 -> (1 + 0.99·1, 9 + 1) = (1.99, 10); x = 1 -> (1 + 0.99·0.99 + 1, 9 + 0.99·1) = (2.9801, 9.99)
        double[] expected = {1 + G * G + 1, 9 + G * 1};
        assertThat(risk.posterior("10k-50k|new")).containsExactly(expected, within(1e-9));

        jdbc.execute("ALTER TABLE saga_risk_stats_off RENAME TO saga_risk_stats");
        risk.flush();
        Map<String, Object> r = row("10k-50k|new");
        assertThat((Double) r.get("alpha")).isCloseTo(expected[0], within(1e-9));
        assertThat((Double) r.get("beta")).isCloseTo(expected[1], within(1e-9));
        assertThat(r.get("observations")).isEqualTo(3L);
    }
}
