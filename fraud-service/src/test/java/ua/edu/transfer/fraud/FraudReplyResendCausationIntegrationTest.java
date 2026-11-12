package ua.edu.transfer.fraud;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/** The tests of {@link FraudReplyResendIntegrationTest} with app.saga.causation-dedup=true. */
@SpringBootTest(properties = {"app.kafka.listeners.enabled=false", "outbox.publisher.enabled=false",
        "spring.kafka.admin.auto-create=false", "app.saga.resend-reply-after=5s", "app.saga.causation-dedup=true"})
class FraudReplyResendCausationIntegrationTest extends FraudReplyResendIntegrationTest {

    /** The reply derived from the stored decision still names the command it answers. */
    @Test
    void theDerivedReply_carriesTheCommandId() {
        jdbc.update("DELETE FROM outbox_events WHERE message_key = ?", command.transferId().toString());
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> service.check(command));
        assertThat((String) replies().get(0).get("payload")).contains(command.commandId().toString());
    }
}
