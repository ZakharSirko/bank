package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import ua.edu.transfer.common.sharding.AccountShards;
import ua.edu.transfer.transfers.config.SagaProperties;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * AIMD admission limit: cut x decrease when the sagas get slow, grown in proportion to the headroom when they are
 * fast, always within [floor, ceiling]; at most one step per target latency, none during the warm-up.
 */
class AdaptiveLimitTest {

    private static final Duration TARGET = Duration.ofSeconds(1);

    private final AtomicLong now = new AtomicLong();

    private AdaptiveLimit limit(int floor, int ceiling, Duration warmup) {
        return new AdaptiveLimit(floor, ceiling, TARGET, 0.1, 0.9, warmup, now::get);
    }

    private void advance(Duration duration) {
        now.addAndGet(duration.toNanos());
    }

    /** A full window: enough completions of this latency, then one target latency later an adjustment. */
    private int window(AdaptiveLimit limit, Duration latency) {
        for (int saga = 0; saga < AdaptiveLimit.MIN_SAMPLES; saga++) {
            limit.observe(latency);
        }
        advance(TARGET);
        return limit.adjust();
    }

    @Test
    void startsAtTheCeiling_cutsByTenPercentWhenTheP90IsAboveTheTarget_andNeverGoesBelowTheFloor() {
        AdaptiveLimit limit = limit(50, 500, Duration.ZERO);
        assertThat(limit.current()).isEqualTo(500);
        assertThat(window(limit, Duration.ofSeconds(3))).isEqualTo(450);
        assertThat(window(limit, Duration.ofSeconds(3))).isEqualTo(405);
        for (int round = 0; round < 40; round++) {
            for (int saga = 0; saga < 100; saga++) {
                limit.observe(Duration.ofMillis(saga < 85 ? 200 : 3000)); // 15 % slow: the p90 is slow
            }
            advance(TARGET);
            limit.adjust();
        }
        assertThat(limit.current()).isEqualTo(50);
    }

    @Test
    void adjustsAtMostOncePerTargetLatency_however_oftenItIsCalled() {
        AdaptiveLimit limit = limit(50, 500, Duration.ZERO);
        for (int tick = 0; tick < 3; tick++) { // the backlog refreshes every 500 ms: twice per window
            for (int saga = 0; saga < AdaptiveLimit.MIN_SAMPLES; saga++) {
                limit.observe(Duration.ofSeconds(5));
            }
            advance(Duration.ofMillis(300));
            limit.adjust();
        }
        assertThat(limit.current()).as("900 ms: the window is still open").isEqualTo(500);
        advance(Duration.ofMillis(100));
        assertThat(limit.adjust()).as("1 s: one cut for the whole window").isEqualTo(450);
        assertThat(limit.adjust()).as("a new window, still open").isEqualTo(450);
    }

    @Test
    void growsInProportionToTheLimitAndTheHeadroom_upToTheCeiling() {
        AdaptiveLimit limit = limit(50, 500, Duration.ZERO);
        for (int round = 0; round < 7; round++) {
            window(limit, Duration.ofSeconds(5)); // 500 x 0.9^7, rounded down each time: 237
        }
        assertThat(limit.current()).isEqualTo(237);
        assertThat(window(limit, Duration.ofMillis(100))).as("237 + 237 x 0.1 x 0.9").isEqualTo(258);
        assertThat(window(limit, Duration.ofMillis(900))).as("258 + 258 x 0.1 x 0.1").isEqualTo(261);
        assertThat(window(limit, Duration.ofMillis(1000))).as("at the target: the least step").isEqualTo(262);
        for (int round = 0; round < 30; round++) {
            window(limit, Duration.ofMillis(100));
        }
        assertThat(limit.current()).isEqualTo(500);
    }

    @Test
    void theFloorStillGrows_byAtLeastOne() {
        AdaptiveLimit limit = limit(1, 10, Duration.ZERO);
        for (int round = 0; round < 30; round++) {
            window(limit, Duration.ofSeconds(5));
        }
        assertThat(limit.current()).isEqualTo(1);
        assertThat(window(limit, Duration.ofMillis(990))).isEqualTo(2);
    }

    @Test
    void warmUp_noAdjustment_andItsLatenciesAreDiscarded() {
        AdaptiveLimit limit = limit(50, 500, Duration.ofSeconds(30));
        advance(Duration.ofMinutes(5));
        assertThat(limit.adjust()).as("no completions yet: no warm-up running").isEqualTo(500);
        for (int second = 0; second < 29; second++) { // cold start: everything slow for 29 s
            for (int saga = 0; saga < 20; saga++) {
                limit.observe(Duration.ofSeconds(4));
            }
            advance(Duration.ofSeconds(1));
            assertThat(limit.adjust()).isEqualTo(500);
        }
        assertThat(window(limit, Duration.ofMillis(200))).as("after the warm-up: only fast sagas count").isEqualTo(500);
        assertThat(window(limit, Duration.ofSeconds(3))).isEqualTo(450);
    }

    @Test
    void aFewSlowSagasBelowThe90thPercentile_doNotCutIt() {
        AdaptiveLimit limit = limit(50, 500, Duration.ZERO);
        window(limit, Duration.ofSeconds(5)); // cut once to leave room to grow
        for (int saga = 0; saga < 100; saga++) {
            limit.observe(Duration.ofMillis(saga < 95 ? 200 : 9000)); // 5 % slow
        }
        advance(TARGET);
        assertThat(limit.adjust()).as("450 + 450 x 0.1 x 0.8").isEqualTo(486);
    }

    @Test
    void tooFewSamples_waitForMore_orForAStaleWindow_andNoCompletionsHoldTheLimit() {
        AdaptiveLimit limit = limit(50, 500, Duration.ZERO);
        limit.observe(Duration.ofSeconds(5)); // a single slow saga is not a signal yet
        advance(TARGET);
        assertThat(limit.adjust()).isEqualTo(500);
        advance(TARGET.multipliedBy(AdaptiveLimit.STALE_WINDOWS - 1));
        assertThat(limit.adjust()).as("few completions, but over several intervals").isEqualTo(450);
        advance(Duration.ofMinutes(1));
        assertThat(limit.adjust()).as("no completions: unchanged").isEqualTo(450);
    }

    @Test
    void invalidSettings_areRefused() {
        assertThatThrownBy(() -> new AdaptiveLimit(0, 500, TARGET, 0.1, 0.9, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(600, 500, TARGET, 0.1, 0.9, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(50, 500, TARGET, 0.1, 1.0, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(50, 500, TARGET, 0, 0.9, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(50, 500, Duration.ZERO, 0.1, 0.9, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(50, 500, TARGET, 0.1, 0.9, Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** In SagaBacklog: slow completions lower the limit admission uses. */
    @Test
    void backlog_admitsByTheAdaptiveLimit() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForObject(anyString(), eq(Long.class))).thenReturn(400L);
        SagaBacklog backlog = new SagaBacklog(jdbc, props(), new SimpleMeterRegistry(), 1, limit(50, 500, Duration.ZERO));
        backlog.refresh();
        assertThat(backlog.saturated()).as("400 in flight, limit 500").isFalse();

        for (int round = 0; round < 3; round++) {
            for (int saga = 0; saga < AdaptiveLimit.MIN_SAMPLES; saga++) {
                backlog.completed(UUID.randomUUID(), Duration.ofSeconds(4));
            }
            advance(TARGET);
            backlog.refresh();                       // 500 -> 450 -> 405 -> 364
        }
        assertThat(backlog.limit()).isEqualTo(364);
        assertThat(backlog.saturated()).as("400 in flight, limit 364").isTrue();
    }

    /** Sharded: a slow shard cuts only its own share; the other shard keeps admitting up to its full share. */
    @Test
    @SuppressWarnings("unchecked")
    void backlog_sharded_aSlowShardCutsOnlyItsOwnShare() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.query(anyString(), any(RowMapper.class)))
                .thenReturn(List.of(new long[]{0, 240}, new long[]{1, 240}));
        AdaptiveLimit[] limits = SagaBacklog.adaptiveLimits(2, 50, 500,
                (floor, ceiling) -> new AdaptiveLimit(floor, ceiling, TARGET, 0.1, 0.9, Duration.ZERO, now::get));
        assertThat(limits).hasSize(2);
        SagaBacklog backlog = new SagaBacklog(jdbc, props(), new SimpleMeterRegistry(), 2, limits);
        UUID inShard0 = accountIn(0);
        UUID inShard1 = accountIn(1);
        backlog.refresh();
        assertThat(backlog.limit()).isEqualTo(500);
        assertThat(backlog.saturated(inShard0)).as("240 of 250").isFalse();

        for (int round = 0; round < 2; round++) {
            for (int saga = 0; saga < AdaptiveLimit.MIN_SAMPLES; saga++) {
                backlog.completed(accountIn(0), Duration.ofSeconds(4)); // shard 0 slow
                backlog.completed(accountIn(1), Duration.ofMillis(100)); // shard 1 fast
            }
            advance(TARGET);
            backlog.refresh();
        }
        assertThat(backlog.shareOf(0)).as("250 -> 225 -> 202").isEqualTo(202);
        assertThat(backlog.shareOf(1)).as("at its ceiling").isEqualTo(250);
        assertThat(backlog.limit()).isEqualTo(452);
        assertThat(backlog.saturated(inShard0)).isTrue();
        assertThat(backlog.saturated(inShard1)).isFalse();

        for (int round = 0; round < 60; round++) {
            for (int saga = 0; saga < AdaptiveLimit.MIN_SAMPLES; saga++) {
                backlog.completed(accountIn(0), Duration.ofSeconds(4));
            }
            advance(TARGET);
            backlog.refresh();
        }
        assertThat(backlog.shareOf(0)).as("the floor of a shard: 50 / 2").isEqualTo(25);
    }

    @Test
    void backlog_needsOneLimitPerShard() {
        assertThatThrownBy(() -> new SagaBacklog(mock(JdbcTemplate.class), props(), new SimpleMeterRegistry(), 2,
                limit(50, 500, Duration.ZERO))).isInstanceOf(IllegalArgumentException.class);
    }

    private static SagaProperties props() {
        return new SagaProperties(Duration.ofSeconds(10), 5, Duration.ofMinutes(2), 50, Duration.ofSeconds(60), 500);
    }

    private static UUID accountIn(int shard) {
        while (true) {
            UUID id = UUID.randomUUID();
            if (AccountShards.of(id, 2) == shard) {
                return id;
            }
        }
    }
}
