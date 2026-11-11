package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.transfers.TestJwt;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferResolution;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.transfers.saga.SagaMessageType.*;

/**
 * app.saga.causation-dedup=true: a reply carrying the commandId it answers is accepted only while the transfer waits
 * for that command; duplicates, late and out-of-order replies, re-sent replies and replies of an earlier command round
 * are dropped, and no processed_messages row is written for accepted ones. A reply without a causationId, StepDelayed
 * and CreditReturned take the processed_messages path. The old path (switch off) is what the other tests run.
 */
@SpringBootTest(properties = {
        "app.saga.causation-dedup=true",
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        // deterministic v3 mode (no exploration): a low-risk transfer is speculative, as in SagaVersionsIntegrationTest
        "saga.v3.exploration=EPSILON",
        "saga.v3.epsilon=0"})
@Testcontainers
class CausationDedupIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired TransferCommandService commands;
    @Autowired TransferSagaService saga;
    @Autowired TransferRepository transfers;
    @Autowired JdbcTemplate jdbc;

    @Test
    void v1_acceptsTheAwaitedReplyOnly_withoutProcessedMessages() {
        UUID id = create(SagaVersion.ORCHESTRATION);
        UUID approved = UUID.randomUUID();

        assertThat(reply(approved, id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.APPLIED);
        assertThat(status(id)).isEqualTo(TransferStatus.RESERVING);
        // the same reply again (re-sent by the participant: same event id) and a duplicate with a new event id
        assertThat(reply(approved, id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.DUPLICATE);
        // out of order: a reply to a command not sent yet
        assertThat(reply(UUID.randomUUID(), id, CREDITED, SagaCommand.CREDIT_BENEFICIARY)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).isEqualTo(TransferStatus.RESERVING);

        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.APPLIED);
        // late: the reserve reply again, after the step moved on
        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).isEqualTo(TransferStatus.CREDITING);
        assertThat(processedReplies()).as("no processed_messages rows for replies accepted by state").isZero();
    }

    @Test
    void aReplyWithoutCausation_StepDelayed_andCreditReturned_takeTheProcessedMessagesPath() {
        UUID id = create(SagaVersion.ORCHESTRATION);
        long before = processedReplies();
        UUID old = UUID.randomUUID();

        assertThat(saga.handle(old, id, FRAUD_APPROVED, null, null)).isEqualTo(HandleResult.APPLIED);
        assertThat(saga.handle(old, id, FRAUD_APPROVED, null, null)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(saga.handle(UUID.randomUUID(), id, STEP_DELAYED, "SHARD_UNAVAILABLE", null)).isEqualTo(HandleResult.APPLIED);
        assertThat(saga.handle(UUID.randomUUID(), id, CREDIT_RETURNED, "BENEFICIARY_NOT_ACTIVE", null))
                .isEqualTo(HandleResult.APPLIED);
        assertThat(processedReplies() - before).isEqualTo(3);
    }

    @Test
    void v3_screening_awaitsBothCommands_eachOnce() {
        UUID id = create(SagaVersion.PARALLEL);
        assertThat(status(id)).as("low risk: speculative, both commands at once").isEqualTo(TransferStatus.SCREENING);
        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.APPLIED);
        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.APPLIED);
        assertThat(status(id)).isEqualTo(TransferStatus.SETTLING);
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.DUPLICATE);
    }

    @Test
    void aReplyOfAnEarlierCommandRound_isDropped() {
        UUID id = create(SagaVersion.ORCHESTRATION);
        reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD);
        reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS);
        UUID roundZeroCredit = SagaMessenger.commandId(transfers.findById(id).orElseThrow(), SagaCommand.CREDIT_BENEFICIARY);
        jdbc.update("UPDATE transfers SET status = 'ACTION_REQUIRED' WHERE id = ?", id);
        saga.resolve(id, TransferResolution.Action.COMPLETE, "checked", TestJwt.OPERATOR); // round 1: CREDITING again

        assertThat(saga.handle(UUID.randomUUID(), id, CREDITED, null, roundZeroCredit))
                .as("round 0 reply").isEqualTo(HandleResult.DUPLICATE);
        assertThat(reply(UUID.randomUUID(), id, CREDITED, SagaCommand.CREDIT_BENEFICIARY))
                .as("round 1 reply").isEqualTo(HandleResult.APPLIED);
        assertThat(status(id)).isEqualTo(TransferStatus.COMPLETING);
    }

    private HandleResult reply(UUID eventId, UUID id, SagaMessageType type, SagaCommand answers) {
        Transfer transfer = transfers.findById(id).orElseThrow();
        return saga.handle(eventId, id, type, null, SagaMessenger.commandId(transfer, answers));
    }

    private UUID create(SagaVersion version) {
        CreateTransferRequest request = new CreateTransferRequest(UUID.randomUUID(), UUID.randomUUID(),
                new MoneyDto(new BigDecimal("1000.00"), CurrencyCode.UAH), "test");
        return version == SagaVersion.ORCHESTRATION
                ? commands.create(TestJwt.CLIENT1, "key-" + UUID.randomUUID(), request).transfer().getId()
                : commands.create(version, TestJwt.CLIENT1, "key-" + UUID.randomUUID(), request).transfer().getId();
    }

    private TransferStatus status(UUID id) {
        return transfers.findById(id).orElseThrow().getStatus();
    }

    private long processedReplies() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE consumer = 'transfer-saga'", Long.class);
        return count == null ? 0 : count;
    }
}
