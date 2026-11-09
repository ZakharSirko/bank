package ua.edu.transfer.account.sharding;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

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
        for (int call = 0; call < 5; call++) {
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
}
