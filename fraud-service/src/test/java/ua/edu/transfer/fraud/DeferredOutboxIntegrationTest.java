package ua.edu.transfer.fraud;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.fraud.outbox.OutboxService;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * app.persistence.deferred-inserts=true in fraud-service: the outbox rows of a transaction go in at its commit, ids in
 * write order, nothing before the commit. The old path is what every other test of this module runs.
 */
@SpringBootTest(properties = {"app.persistence.deferred-inserts=true", "app.kafka.listeners.enabled=false",
        "outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false"})
@Testcontainers
class DeferredOutboxIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired OutboxService outbox;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired JdbcTemplate jdbc;

    @Test
    void outboxRows_goInAtTheCommit_inWriteOrder() {
        String key = "fraud-" + UUID.randomUUID();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            for (int seq = 0; seq < 300; seq++) {
                outbox.enqueue(UUID.randomUUID(), "fraud.events", key, "FraudApproved", seq);
            }
            assertThat(payloadsOf(key)).as("not in the table before the commit").isEmpty();
        });
        List<String> expected = new ArrayList<>();
        for (int seq = 0; seq < 300; seq++) {
            expected.add(String.valueOf(seq));
        }
        assertThat(payloadsOf(key)).containsExactlyElementsOf(expected);
    }

    private List<String> payloadsOf(String key) {
        return jdbc.queryForList("SELECT payload FROM outbox_events WHERE message_key = ? ORDER BY id", String.class, key);
    }
}
