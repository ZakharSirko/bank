package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import ua.edu.transfer.transfers.config.SagaProperties;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** AIMD admission limit: cut when the sagas get slow, grown back when they are fast, always within [floor, ceiling]. */
class AdaptiveLimitTest {

    private static final Duration TARGET = Duration.ofSeconds(1);

    @Test
    void startsAtTheCeiling_cutsWhenTheP90IsAboveTheTarget_andNeverGoesBelowTheFloor() {
        AdaptiveLimit limit = new AdaptiveLimit(50, 500, TARGET, 10, 0.8);
        assertThat(limit.current()).isEqualTo(500);
        for (int window = 0; window < 30; window++) {
            for (int saga = 0; saga < 100; saga++) {
                limit.observe(Duration.ofMillis(saga < 85 ? 200 : 3000)); // 15 % slow: the p90 is slow
            }
            limit.adjust();
        }
        assertThat(limit.current()).isEqualTo(50);
    }

    @Test
    void growsBackAdditivelyWhenFast_upToTheCeiling_andHoldsWithoutCompletions() {
        AdaptiveLimit limit = new AdaptiveLimit(50, 500, TARGET, 10, 0.8);
        limit.observe(Duration.ofSeconds(5));
        assertThat(limit.adjust()).isEqualTo(400);
        limit.observe(Duration.ofMillis(100));
        assertThat(limit.adjust()).isEqualTo(410);
        assertThat(limit.adjust()).as("no completions: unchanged").isEqualTo(410);
        for (int window = 0; window < 20; window++) {
            limit.observe(Duration.ofMillis(100));
            limit.adjust();
        }
        assertThat(limit.current()).isEqualTo(500);
    }

    @Test
    void aFewSlowSagasBelowThe90thPercentile_doNotCutIt() {
        AdaptiveLimit limit = new AdaptiveLimit(50, 500, TARGET, 10, 0.8);
        limit.observe(Duration.ofSeconds(5)); // cut once to leave room to grow
        limit.adjust();
        for (int saga = 0; saga < 100; saga++) {
            limit.observe(Duration.ofMillis(saga < 95 ? 200 : 9000)); // 5 % slow
        }
        assertThat(limit.adjust()).isEqualTo(410);
    }

    @Test
    void invalidBounds_areRefused() {
        assertThatThrownBy(() -> new AdaptiveLimit(0, 500, TARGET, 10, 0.8)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(600, 500, TARGET, 10, 0.8)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdaptiveLimit(50, 500, TARGET, 10, 1.0)).isInstanceOf(IllegalArgumentException.class);
    }

    /** In SagaBacklog: slow completions lower the limit admission uses; the per-shard shares follow it. */
    @Test
    void backlog_admitsByTheAdaptiveLimit() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.queryForObject(anyString(), eq(Long.class))).thenReturn(300L);
        SagaProperties props = new SagaProperties(Duration.ofSeconds(10), 5, Duration.ofMinutes(2), 50,
                Duration.ofSeconds(60), 500);
        SagaBacklog backlog = new SagaBacklog(jdbc, props, new SimpleMeterRegistry(), 1,
                new AdaptiveLimit(50, 500, TARGET, 10, 0.8));
        backlog.refresh();
        assertThat(backlog.saturated()).as("300 in flight, limit 500").isFalse();

        for (int window = 0; window < 3; window++) {
            backlog.completed(Duration.ofSeconds(4));
            backlog.refresh();                       // 500 -> 400 -> 320 -> 256
        }
        assertThat(backlog.limit()).isEqualTo(256);
        assertThat(backlog.saturated()).as("300 in flight, limit 256").isTrue();
    }
}
