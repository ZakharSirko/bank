package ua.edu.transfer.fraud;

import org.junit.jupiter.api.BeforeEach;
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
import ua.edu.transfer.fraud.domain.CurrencyCode;
import ua.edu.transfer.fraud.messaging.FraudCommand;
import ua.edu.transfer.fraud.service.FraudCheckService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A retried CheckFraud (the orchestrator repeats a command whose reply it never got) is answered again: the original
 * reply is published again once it is older than app.saga.resend-reply-after; when it was purged, the stored decision
 * gives the same reply (same event id). A redelivery right after the reply went out sends nothing more.
 */
@SpringBootTest(properties = {"app.kafka.listeners.enabled=false", "outbox.publisher.enabled=false",
        "spring.kafka.admin.auto-create=false", "app.saga.resend-reply-after=5s"})
@Testcontainers
class FraudReplyResendIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired FraudCheckService service;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired JdbcTemplate jdbc;

    FraudCommand command;

    @BeforeEach
    void checkOnce() {
        command = new FraudCommand(UUID.randomUUID(), FraudCommand.CHECK_FRAUD, UUID.randomUUID(), null,
                UUID.randomUUID(), UUID.randomUUID(), new FraudCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH),
                0, Instant.now(), UUID.randomUUID());
        assertThat(check()).isTrue();
    }

    @Test
    void aRetriedCommand_republishesTheOriginalReply_whenItWentOutLongerAgo() {
        markPublished("10 minutes");

        assertThat(check()).as("a duplicate is not checked again").isFalse();

        List<Map<String, Object>> replies = replies();
        assertThat(replies).hasSize(1);
        assertThat(replies.get(0).get("published_at")).as("published again").isNull();
    }

    @Test
    void aRedeliveryRightAfterTheReply_sendsNothingMore() {
        markPublished("1 second");

        check();

        assertThat(replies()).hasSize(1);
        assertThat(replies().get(0).get("published_at")).as("left alone: the reply is on its way").isNotNull();
    }

    @Test
    void aRetriedCommand_whoseReplyWasPurged_isAnsweredFromTheStoredDecision() {
        Map<String, Object> original = replies().get(0);
        jdbc.update("DELETE FROM outbox_events WHERE message_key = ?", command.transferId().toString());

        check();

        List<Map<String, Object>> replies = replies();
        assertThat(replies).hasSize(1);
        assertThat(replies.get(0).get("event_id")).as("same event id").isEqualTo(original.get("event_id"));
        assertThat(replies.get(0).get("event_type")).isEqualTo(original.get("event_type"));
        assertThat(replies.get(0).get("published_at")).isNull();
    }

    /** The reply derived from the stored decision still names the command it answers. */
    @Test
    void theDerivedReply_carriesTheCommandId() {
        jdbc.update("DELETE FROM outbox_events WHERE message_key = ?", command.transferId().toString());
        check();
        assertThat((String) replies().get(0).get("payload")).contains(command.commandId().toString());
    }

    private boolean check() {
        Boolean checked = new TransactionTemplate(transactionManager).execute(status -> service.check(command).isPresent());
        return Boolean.TRUE.equals(checked);
    }

    private void markPublished(String ago) {
        jdbc.update("UPDATE outbox_events SET published_at = now() - ?::interval WHERE message_key = ?", ago,
                command.transferId().toString());
    }

    List<Map<String, Object>> replies() {
        return jdbc.queryForList("SELECT event_id, event_type, published_at, payload::text AS payload FROM outbox_events "
                + "WHERE message_key = ? ORDER BY id", command.transferId().toString());
    }
}
