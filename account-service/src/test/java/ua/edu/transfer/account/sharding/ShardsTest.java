package ua.edu.transfer.account.sharding;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.net.ConnectException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShardsTest {

    private final Shards two = new Shards(true, List.of("jdbc:a", "jdbc:b"));

    @AfterEach
    void tearDown() {
        TransactionSynchronizationManager.setActualTransactionActive(false);
    }

    @Test
    void withoutSharding_everythingIsShardZero_andNoContextIsSet() {
        Shards single = Shards.single();
        assertThat(single.count()).isOne();
        assertThat(single.of(UUID.randomUUID())).isZero();
        assertThat(single.call(0, ShardContext::current)).isNull();
    }

    @Test
    void shardOfAnAccount_isStable_andSpreadsRandomIdsEvenly() {
        UUID id = UUID.fromString("3f2b8c1e-5a77-4f0e-9d1c-2b6a1e0f4a10");
        assertThat(two.of(id)).isEqualTo(two.of(UUID.fromString(id.toString())));
        // (msb ^ lsb) mod K: reproducible outside Java (driver scripts)
        assertThat(two.of(id)).isEqualTo((int) Math.floorMod(0x3f2b8c1e5a774f0eL ^ 0x9d1c2b6a1e0f4a10L, 2L));
        int inFirst = 0;
        for (int index = 0; index < 10_000; index++) {
            inFirst += two.of(UUID.randomUUID()) == 0 ? 1 : 0;
        }
        assertThat(inFirst).isBetween(4_700, 5_300);
    }

    @Test
    void call_setsTheShardForTheWork_andRestoresThePreviousOne() {
        assertThat(two.call(1, () -> two.call(0, ShardContext::current))).isZero();
        assertThat(two.call(1, ShardContext::current)).isOne();
        assertThat(ShardContext.current()).isNull();
    }

    @Test
    void switchingShardInsideATransaction_isRefused() {
        two.run(0, () -> {
            TransactionSynchronizationManager.setActualTransactionActive(true);
            try {
                assertThat(two.call(0, ShardContext::current)).as("the same shard is fine").isZero();
                assertThatThrownBy(() -> two.call(1, ShardContext::current)).isInstanceOf(IllegalStateException.class);
            } finally {
                TransactionSynchronizationManager.setActualTransactionActive(false);
            }
        });
    }

    @Test
    void enabledWithoutUrls_failsAtStartup() {
        assertThatThrownBy(() -> new Shards(true, List.of())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> two.call(2, () -> null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void connectionFailures_openTheShardsBreaker_soCallsAreRefusedAtOnce_andOtherShardsAndBusinessErrorsAreUnaffected() {
        for (int call = 0; call < Shards.DEFAULT_CONSECUTIVE_FAILURES; call++) {
            assertThatThrownBy(() -> two.run(1, () -> {
                throw new CannotGetJdbcConnectionException("no connection");
            })).isInstanceOf(CannotGetJdbcConnectionException.class);
        }
        assertThatThrownBy(() -> two.run(1, () -> { })).isInstanceOf(ShardUnavailableException.class);
        assertThat(two.breaker(1).getState()).isEqualTo(CircuitBreaker.State.OPEN);

        for (int call = 0; call < 10; call++) {
            assertThatThrownBy(() -> two.run(0, () -> {
                throw new IllegalStateException("insufficient funds");
            })).isInstanceOf(IllegalStateException.class);
        }
        assertThat(two.call(0, () -> "fine")).isEqualTo("fine");
        assertThat(two.breaker(0).getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    /** An outage after a long healthy run: a few failed calls open the breaker, the earlier successes do not delay it. */
    @Test
    void afterManySuccesses_aFewConnectionFailuresInARow_openTheBreaker() {
        for (int call = 0; call < 1000; call++) {
            two.run(1, () -> { });
        }
        for (int call = 0; call < Shards.DEFAULT_CONSECUTIVE_FAILURES; call++) {
            assertThatThrownBy(() -> two.run(1, down())).isInstanceOf(CannotGetJdbcConnectionException.class);
        }
        assertThat(two.breaker(1).getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThatThrownBy(() -> two.run(1, () -> { })).isInstanceOf(ShardUnavailableException.class);
        assertThat(two.breaker(0).getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    /** Without the in-a-row rule the count-based window alone opens it within the window, however many came before. */
    @Test
    void countBasedWindow_opensWithinTheWindow_evenAfterManySuccesses() {
        Shards windowOnly = new Shards(true, List.of("jdbc:a", "jdbc:b"), Duration.ofSeconds(5), 10, 0);
        for (int call = 0; call < 1000; call++) {
            windowOnly.run(1, () -> { });
        }
        for (int call = 0; call < 5; call++) { // 5 of the last 10 calls failed: 50 %
            assertThat(windowOnly.breaker(1).getState()).isEqualTo(CircuitBreaker.State.CLOSED);
            assertThatThrownBy(() -> windowOnly.run(1, down())).isInstanceOf(CannotGetJdbcConnectionException.class);
        }
        assertThat(windowOnly.breaker(1).getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    /** Only failures in a row count for the run: a success or a business error in between starts it again. */
    @Test
    void aSuccessOrABusinessErrorBetweenFailures_breaksTheRun() {
        Shards wideWindow = new Shards(true, List.of("jdbc:a", "jdbc:b"), Duration.ofSeconds(5), 100, 3);
        for (int call = 0; call < 1000; call++) {
            wideWindow.run(1, () -> { });
        }
        for (int round = 0; round < 6; round++) {
            for (int call = 0; call < 2; call++) {
                assertThatThrownBy(() -> wideWindow.run(1, down())).isInstanceOf(CannotGetJdbcConnectionException.class);
            }
            if (round % 2 == 0) {
                wideWindow.run(1, () -> { });
            } else {
                assertThatThrownBy(() -> wideWindow.run(1, () -> {
                    throw new IllegalStateException("insufficient funds");
                })).isInstanceOf(IllegalStateException.class);
            }
        }
        assertThat(wideWindow.breaker(1).getState()).as("12 of the last 100 calls failed, never 3 in a row")
                .isEqualTo(CircuitBreaker.State.CLOSED);
        for (int call = 0; call < 3; call++) {
            assertThatThrownBy(() -> wideWindow.run(1, down())).isInstanceOf(CannotGetJdbcConnectionException.class);
        }
        assertThat(wideWindow.breaker(1).getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    /** A pool that only ran out of connections is a live database under load: no breaker, no parking. */
    @Test
    void poolExhaustion_isNotAnOutage_butAPoolTimeoutCausedByAConnectionErrorIs() {
        SQLTransientConnectionException exhausted =
                new SQLTransientConnectionException("account-shard-1 - Connection is not available, request timed out");
        for (int call = 0; call < 20; call++) {
            assertThatThrownBy(() -> two.run(1, () -> {
                throw new CannotGetJdbcConnectionException("no connection", exhausted);
            })).isInstanceOf(CannotGetJdbcConnectionException.class);
        }
        assertThat(two.breaker(1).getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(Shards.unreachable(new CannotGetJdbcConnectionException("no connection", exhausted))).isFalse();

        SQLTransientConnectionException refused = new SQLTransientConnectionException(
                "account-shard-1 - Connection is not available", "08001",
                new SQLException("Connection to account-db-2:5432 refused", "08001", new ConnectException("refused")));
        assertThat(Shards.unreachable(new CannotGetJdbcConnectionException("no connection", refused))).isTrue();
    }

    @Test
    void invalidBreakerSettings_areRefused() {
        assertThatThrownBy(() -> new Shards(true, List.of("jdbc:a"), Duration.ofSeconds(5), 0, 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Shards(true, List.of("jdbc:a"), Duration.ofSeconds(5), 10, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Runnable down() {
        return () -> {
            throw new CannotGetJdbcConnectionException("no connection",
                    new SQLException("Connection refused", "08001", new ConnectException("refused")));
        };
    }
}
