package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.common.sharding.AccountShards;
import ua.edu.transfer.transfers.TestJwt;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two account shards, max-in-flight 4 (2 per shard). Sagas crediting a beneficiary in shard 1 - stuck while that
 * shard's database is down - count against shard 1, not against their senders' shard 0: transfers within shard 0 are
 * still admitted, transfers that need shard 1 are refused. (Counted by the sender's shard, the stuck sagas used up
 * shard 0's share and stopped the healthy shard too.)
 */
@SpringBootTest(properties = {
        "transfer.saga.account-shards=2",
        "transfer.saga.max-in-flight=4",
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class SagaBacklogShardsIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired TransferCommandService commands;
    @Autowired SagaBacklog backlog;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE outbox_events, transfer_history, transfers CASCADE");
        backlog.refresh();
    }

    @Test
    void sagasCreditingInADownShard_countAgainstThatShard_notAgainstTheSendersShard() {
        for (int index = 0; index < 2; index++) {
            UUID id = commands.create(TestJwt.CLIENT1, "key-" + UUID.randomUUID(), new CreateTransferRequest(inShard(0),
                    inShard(1), new MoneyDto(new BigDecimal("10.00"), CurrencyCode.UAH), "to shard 1")).transfer().getId();
            jdbc.update("UPDATE transfers SET status = 'CREDITING' WHERE id = ?", id);
        }
        backlog.refresh();

        assertThat(backlog.saturated(inShard(0), inShard(0))).as("within the healthy shard: admitted").isFalse();
        assertThat(backlog.saturated(inShard(0), inShard(1))).as("needs the full shard 1").isTrue();
        assertThat(backlog.saturated(inShard(1), inShard(1))).isTrue();
    }

    @Test
    void sagasReservingInTheSendersShard_countAgainstIt() {
        for (int index = 0; index < 2; index++) {
            UUID id = commands.create(TestJwt.CLIENT1, "key-" + UUID.randomUUID(), new CreateTransferRequest(inShard(0),
                    inShard(1), new MoneyDto(new BigDecimal("10.00"), CurrencyCode.UAH), "reserving")).transfer().getId();
            jdbc.update("UPDATE transfers SET status = 'RESERVING' WHERE id = ?", id);
        }
        backlog.refresh();

        assertThat(backlog.saturated(inShard(0), inShard(0))).isTrue();
        assertThat(backlog.saturated(inShard(1), inShard(1))).isFalse();
    }

    private static UUID inShard(int shard) {
        UUID id;
        do {
            id = UUID.randomUUID();
        } while (AccountShards.of(id, 2) != shard);
        return id;
    }
}
