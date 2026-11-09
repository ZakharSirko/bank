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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SagaBacklogTest {

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);

    private SagaBacklog backlog(int maxInFlight, long inFlight) {
        SagaProperties props = new SagaProperties(Duration.ofSeconds(10), 5, Duration.ofMinutes(2), 50,
                Duration.ofSeconds(60), maxInFlight);
        when(jdbc.queryForObject(anyString(), eq(Long.class))).thenReturn(inFlight);
        SagaBacklog backlog = new SagaBacklog(jdbc, props, new SimpleMeterRegistry());
        backlog.refresh();
        return backlog;
    }

    @Test
    void stepTimeoutGrowsWithTheShareOfSagasInFlight_upToThreeTimes() {
        assertThat(backlog(500, 0).stepTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(backlog(500, 250).stepTimeout()).isEqualTo(Duration.ofSeconds(20));
        assertThat(backlog(500, 500).stepTimeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(backlog(500, 5000).stepTimeout()).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void newTransfersAreRefusedOnlyAtTheLimit_andZeroDisablesTheLimit() {
        assertThat(backlog(500, 499).saturated()).isFalse();
        assertThat(backlog(500, 500).saturated()).isTrue();
        assertThat(backlog(0, 100_000).saturated()).isFalse();
        assertThat(backlog(0, 100_000).stepTimeout()).isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    void databaseUnavailable_keepsTheLastKnownValue() {
        SagaBacklog backlog = backlog(500, 300);
        when(jdbc.queryForObject(anyString(), eq(Long.class)))
                .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("down"));
        backlog.refresh();
        assertThat(backlog.inFlight()).isEqualTo(300);
    }

    /** Sharded account-db: each sender shard has max-in-flight / K; a full shard (e.g. its database is down) refuses
     *  only its own senders. */
    @Test
    void withAccountShards_admissionIsPerShardOfTheSender() {
        SagaProperties props = new SagaProperties(Duration.ofSeconds(10), 5, Duration.ofMinutes(2), 50,
                Duration.ofSeconds(60), 500);
        doReturn(List.of(new long[]{1, 250}, new long[]{0, 10})).when(jdbc).query(anyString(), any(RowMapper.class));
        SagaBacklog backlog = new SagaBacklog(jdbc, props, new SimpleMeterRegistry(), 2);
        backlog.refresh();

        UUID inShard0 = account(0);
        UUID inShard1 = account(1);
        assertThat(backlog.inFlight()).isEqualTo(260);
        assertThat(backlog.saturated(inShard1)).as("shard 1 used its share of 250").isTrue();
        assertThat(backlog.saturated(inShard0)).isFalse();
        assertThat(backlog.saturated()).as("the global limit is not reached").isFalse();
    }

    @Test
    void withOneShard_admissionIsTheGlobalLimit() {
        assertThat(backlog(500, 500).saturated(UUID.randomUUID())).isTrue();
        assertThat(backlog(500, 499).saturated(UUID.randomUUID())).isFalse();
    }

    private static UUID account(int shard) {
        while (true) {
            UUID id = UUID.randomUUID();
            if (AccountShards.of(id, 2) == shard) {
                return id;
            }
        }
    }
}
