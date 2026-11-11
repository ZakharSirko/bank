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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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
    @Autowired ua.edu.transfer.transfers.saga.rass.RiskEstimator risk;
    @Autowired ua.edu.transfer.transfers.saga.rass.CostModel costs;

    /** Each test from a clean state: the v3 mode depends on the risk statistics and costs earlier tests leave behind. */
    @BeforeEach
    void clean() {
        risk.reset();
        jdbc.execute("TRUNCATE processed_messages, outbox_events, transfer_history, transfer_resolutions, transfers, "
                + "saga_risk_stats CASCADE");
        risk.reset();
        costs.reset();
    }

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

    /** v3 SCREENING, the other order: fraud first, then the reservation; each accepted once, no processed rows. */
    @Test
    void v3_screening_fraudFirst_thenReserve_eachOnce_withoutProcessedMessages() {
        UUID id = create(SagaVersion.PARALLEL);
        assertThat(status(id)).isEqualTo(TransferStatus.SCREENING);
        long before = processedReplies();
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.APPLIED);
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).as("still waiting for the reservation").isEqualTo(TransferStatus.SCREENING);
        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.APPLIED);
        assertThat(status(id)).isEqualTo(TransferStatus.SETTLING);
        assertThat(reply(UUID.randomUUID(), id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(processedReplies() - before).as("no processed_messages rows in v3 either").isZero();
    }

    /**
     * A reply re-sent by the participant (resend-on-duplicate: same event id, same causationId) that arrives before the
     * original is accepted; the original then is dropped, and so is a reply to the same command with another outcome
     * (e.g. one derived from a later state).
     */
    @Test
    void aResentReply_beforeTheOriginal_isAcceptedOnce_andAnotherOutcomeForTheSameCommandIsDropped() {
        UUID id = create(SagaVersion.ORCHESTRATION);
        reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD);
        UUID replyId = UUID.randomUUID(); // the participant's deterministic reply id

        assertThat(reply(replyId, id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).as("the re-sent copy")
                .isEqualTo(HandleResult.APPLIED);
        assertThat(reply(replyId, id, FUNDS_RESERVED, SagaCommand.RESERVE_FUNDS)).as("the original, late")
                .isEqualTo(HandleResult.DUPLICATE);
        assertThat(reply(UUID.randomUUID(), id, RESERVE_FAILED, SagaCommand.RESERVE_FUNDS)).as("another outcome")
                .isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).isEqualTo(TransferStatus.CREDITING);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM transfer_history WHERE transfer_id = ? "
                + "AND to_status = 'CREDITING'", Integer.class, id)).isOne();
    }

    /** StepDelayed and CreditReturned are notices, not steps: processed_messages even with a causationId; once each. */
    @Test
    void stepDelayedAndCreditReturned_withACausationId_stayIdempotent() {
        UUID id = create(SagaVersion.ORCHESTRATION);
        UUID awaited = SagaMessenger.commandId(transfers.findById(id).orElseThrow(), SagaCommand.CHECK_FRAUD);
        UUID delayed = UUID.randomUUID();
        long before = processedReplies();

        assertThat(saga.handle(delayed, id, STEP_DELAYED, "SHARD_UNAVAILABLE", awaited)).isEqualTo(HandleResult.APPLIED);
        assertThat(saga.handle(delayed, id, STEP_DELAYED, "SHARD_UNAVAILABLE", awaited)).isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).as("a notice moves no step").isEqualTo(TransferStatus.FRAUD_CHECK);
        assertThat(reply(UUID.randomUUID(), id, FRAUD_APPROVED, SagaCommand.CHECK_FRAUD))
                .as("the awaited reply is still accepted after the notice").isEqualTo(HandleResult.APPLIED);

        UUID returned = UUID.randomUUID();
        assertThat(saga.handle(returned, id, CREDIT_RETURNED, "BENEFICIARY_NOT_ACTIVE", awaited))
                .isEqualTo(HandleResult.APPLIED);
        assertThat(saga.handle(returned, id, CREDIT_RETURNED, "BENEFICIARY_NOT_ACTIVE", awaited))
                .isEqualTo(HandleResult.DUPLICATE);
        assertThat(saga.handle(UUID.randomUUID(), id, CREDIT_RETURNED, "BENEFICIARY_NOT_ACTIVE", awaited))
                .as("recorded once").isEqualTo(HandleResult.DUPLICATE);
        assertThat(processedReplies() - before).as("rows for the notices only").isEqualTo(3);
    }

    /** v2 is driven by choreography events (processed_messages, as before); a reply with a causationId moves nothing. */
    @Test
    void v2_choreographyEvents_areUnaffected() {
        UUID id = create(SagaVersion.CHOREOGRAPHY);
        long before = processedChoreography();
        UUID first = UUID.randomUUID();
        assertThat(saga.handleChoreography(first, id, FRAUD_APPROVED, null)).isEqualTo(HandleResult.APPLIED);
        assertThat(saga.handleChoreography(first, id, FRAUD_APPROVED, null)).isEqualTo(HandleResult.DUPLICATE);
        TransferStatus afterFraud = status(id);
        assertThat(saga.handle(UUID.randomUUID(), id, FUNDS_RESERVED, null, UUID.randomUUID()))
                .as("v2 awaits no command reply").isEqualTo(HandleResult.DUPLICATE);
        assertThat(status(id)).isEqualTo(afterFraud);
        for (SagaMessageType event : List.of(FUNDS_RESERVED, CREDITED, DEBITED)) {
            assertThat(saga.handleChoreography(UUID.randomUUID(), id, event, null)).as(event.name())
                    .isEqualTo(HandleResult.APPLIED);
        }
        assertThat(status(id)).isEqualTo(TransferStatus.COMPLETED);
        assertThat(processedChoreography() - before).as("one row per event, as before").isEqualTo(4);
    }

    /**
     * Two deliveries of the same reply at once (two consumers after a rebalance): the transfer row lock (lockById, FOR
     * UPDATE) serialises them; the second sees the new status and is dropped. One transition each time.
     */
    @Test
    void concurrentDeliveries_ofTheSameReply_oneIsApplied() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 20; round++) {
                UUID id = create(SagaVersion.ORCHESTRATION);
                UUID eventId = UUID.randomUUID();
                UUID causation = SagaMessenger.commandId(transfers.findById(id).orElseThrow(), SagaCommand.CHECK_FRAUD);
                CyclicBarrier start = new CyclicBarrier(2);
                Callable<HandleResult> delivery = () -> {
                    start.await();
                    return saga.handle(eventId, id, FRAUD_APPROVED, null, causation);
                };
                List<HandleResult> outcomes = new ArrayList<>();
                for (Future<HandleResult> result : pool.invokeAll(List.of(delivery, delivery))) {
                    outcomes.add(result.get());
                }
                assertThat(outcomes).as("round " + round)
                        .containsExactlyInAnyOrder(HandleResult.APPLIED, HandleResult.DUPLICATE);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM transfer_history WHERE transfer_id = ? "
                        + "AND to_status = 'RESERVING'", Integer.class, id)).as("round " + round).isOne();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private long processedChoreography() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE consumer = 'transfer-choreography'",
                Long.class);
        return count == null ? 0 : count;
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
