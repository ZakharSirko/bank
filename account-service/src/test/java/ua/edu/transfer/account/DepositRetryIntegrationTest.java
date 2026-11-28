package ua.edu.transfer.account;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.DepositService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.OPERATOR;

/**
 * A client retries a deposit while the first request is still running (same Idempotency-Key, same request): the retry
 * is answered as a replay of the first deposit, and the account is credited once. Both requests are held on the
 * account lock until both have passed the first idempotency check, so they really overlap.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false"})
@Testcontainers
class DepositRetryIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired AccountOpening opening;
    @Autowired DepositService deposits;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired JdbcTemplate jdbc;

    @Test
    void aConcurrentRetry_isAReplay_andCreditsOnce() throws Exception {
        Account account = opening.open(new CreateAccountRequest(CLIENT1, CurrencyCode.UAH, "acc", null));
        DepositRequest request = new DepositRequest(new BigDecimal("100.00"), CurrencyCode.UAH, "salary");
        String key = "retry-" + Instant.now().toEpochMilli();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            jdbc.queryForList("SELECT id FROM accounts WHERE id = ? FOR UPDATE", account.getId());
            locked.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }));
        holder.start();
        assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();
        try {
            List<Future<DepositService.Result>> results = new ArrayList<>();
            for (int index = 0; index < 2; index++) {
                results.add(pool.submit(() -> deposits.deposit(account.getId(), OPERATOR, key, request)));
            }
            awaitLockWaiters(account, 2);
            release.countDown();
            holder.join(10_000);

            List<DepositService.Result> done = new ArrayList<>();
            for (Future<DepositService.Result> result : results) {
                done.add(result.get(30, TimeUnit.SECONDS));
            }
            assertThat(done).extracting(DepositService.Result::replayed).containsExactlyInAnyOrder(false, true);
            assertThat(done.get(0).deposit().getId()).isEqualTo(done.get(1).deposit().getId());
            assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, account.getId()))
                    .isEqualByComparingTo("100.00");
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /** Waits until this many sessions wait for a row lock on accounts (both deposits are past their first check). */
    private void awaitLockWaiters(Account account, int count) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            Integer waiting = jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                    + "AND query ILIKE '%from accounts%'", Integer.class);
            if (waiting != null && waiting >= count) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("the deposits did not reach the account lock");
    }
}
