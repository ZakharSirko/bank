package ua.edu.transfer.transfers;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferResolution;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.dto.ReviewDecision;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.saga.HandleResult;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;
import ua.edu.transfer.transfers.saga.rass.RiskEstimator;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ua.edu.transfer.transfers.saga.SagaMessageType.*;

/**
 * v2 (choreography) and v3 (RASS) on real PostgreSQL. Kafka is off: participant replies/events are fed in directly and
 * the sent messages are read from the outbox. Epsilon-greedy with epsilon = 0, so the v3 mode comes from the model alone
 * (deterministic; Thompson sampling is covered by RassModelTest with a seeded generator).
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        "saga.v3.exploration=EPSILON",
        "saga.v3.epsilon=0"})
@AutoConfigureMockMvc
@Testcontainers
class SagaVersionsIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired JdbcTemplate jdbc;
    @Autowired TransferRepository transfers;
    @Autowired TransferCommandService commands;
    @Autowired TransferSagaService saga;
    @Autowired RiskEstimator risk;
    @Autowired ua.edu.transfer.transfers.saga.rass.CostModel costs;
    @Autowired MockMvc mvc;

    @BeforeEach
    void clean() {
        risk.reset();   // risk statistics are written in batches: nothing from the previous test gets written after TRUNCATE
        jdbc.execute("TRUNCATE processed_messages, outbox_events, transfer_history, transfer_resolutions, transfers, saga_risk_stats CASCADE");
        risk.reset();
        costs.reset(); // dL and C_comp at their initial values (participants "reply" within milliseconds in tests)
    }

    private UUID create(SagaVersion version, String amount) {
        return commands.create(version, TestJwt.CLIENT1, "key-" + UUID.randomUUID(), new CreateTransferRequest(
                UUID.randomUUID(), UUID.randomUUID(), new MoneyDto(new BigDecimal(amount), CurrencyCode.UAH), "test"))
                .transfer().getId();
    }

    private void reply(UUID id, SagaMessageType type, String reason) {
        assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, type, reason), type.name());
    }

    private void event(UUID id, SagaMessageType type, String reason) {
        assertEquals(HandleResult.APPLIED, saga.handleChoreography(UUID.randomUUID(), id, type, reason), type.name());
    }

    private Transfer get(UUID id) {
        return transfers.findById(id).orElseThrow();
    }

    private List<String> outbox(String topic) {
        return jdbc.queryForList("SELECT event_type FROM outbox_events WHERE topic = ? ORDER BY id", String.class, topic);
    }

    // ============================== v2: choreography ==============================

    @Test
    void v2_publishesTransferRequested_noCommands_statusIsAProjectionOfEvents() {
        UUID id = create(SagaVersion.CHOREOGRAPHY, "300.00");

        assertEquals(List.of("TransferRequested"), outbox("transfer.choreography"));
        assertTrue(outbox("fraud.commands").isEmpty() && outbox("account.commands").isEmpty(), "there is no coordinator");
        assertEquals(TransferStatus.FRAUD_CHECK, get(id).getStatus());

        event(id, FRAUD_APPROVED, null);
        assertEquals(TransferStatus.RESERVING, get(id).getStatus());
        event(id, FUNDS_RESERVED, null);
        event(id, CREDITED, null);
        event(id, DEBITED, null);

        Transfer transfer = get(id);
        assertEquals(TransferStatus.COMPLETED, transfer.getStatus());
        assertNotNull(transfer.getCompletedAt());
        assertTrue(outbox("account.commands").isEmpty(), "transfer-service gave the participants no commands");
        assertTrue(outbox("transfer.events").contains("TransferCompleted"), "fraud-service learns about the known recipient");
    }

    @Test
    void v2_failurePath_compensationIsTriggeredByEvents() {
        UUID id = create(SagaVersion.CHOREOGRAPHY, "300.00");
        event(id, FRAUD_APPROVED, null);
        event(id, FUNDS_RESERVED, null);
        event(id, CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");
        assertEquals(TransferStatus.COMPENSATING, get(id).getStatus());
        event(id, FUNDS_RELEASED, null);
        assertEquals(TransferStatus.FAILED, get(id).getStatus());
        assertEquals("BENEFICIARY_NOT_ACTIVE", get(id).getReason());
    }

    @Test
    void v2_watchdogOnlyMarksStalledTransfer_andProjectionResumesOnLateEvent() {
        UUID id = create(SagaVersion.CHOREOGRAPHY, "300.00");
        jdbc.update("UPDATE transfers SET next_retry_at = now() - interval '1 second' WHERE id = ?", id);

        assertEquals(1, saga.retryDueTransfers());
        assertEquals(TransferStatus.ACTION_REQUIRED, get(id).getStatus());
        assertEquals("STALLED_IN_FRAUD_CHECK", get(id).getReason());
        assertTrue(outbox("fraud.commands").isEmpty(), "the watchdog repeats nothing");

        event(id, FRAUD_APPROVED, null);                    // fraud-service recovered: the event arrived late
        assertEquals(TransferStatus.RESERVING, get(id).getStatus());
    }

    @Test
    void v2_review_publishesReviewApproved_forAccountService_andManualResolutionIsNotAvailable() {
        UUID id = create(SagaVersion.CHOREOGRAPHY, "60000.00");
        event(id, FRAUD_REVIEW, "FRAUD_REVIEW:LARGE_AMOUNT;score=60");
        assertEquals(TransferStatus.MANUAL_REVIEW, get(id).getStatus());

        saga.review(id, ReviewDecision.APPROVE, "checked");
        assertEquals(TransferStatus.RESERVING, get(id).getStatus());
        assertEquals(List.of("TransferRequested", "ReviewApproved"), outbox("transfer.choreography"));

        assertEquals(HandleResult.IGNORED, saga.handle(UUID.randomUUID(), id, FRAUD_APPROVED, null),
                "replies on command topics do not concern v2");
        jdbc.update("UPDATE transfers SET status = 'ACTION_REQUIRED' WHERE id = ?", id);
        assertThrows(ConflictException.class,
                () -> saga.resolve(id, TransferResolution.Action.COMPLETE, "x", TestJwt.OPERATOR));
    }

    /** A stalled v2 transfer with the funds reserved: the operator's ROLLBACK asks account-service to release them. */
    @Test
    void v2_stalledTransfer_rollbackPublishesReleaseRequested_andTheProjectionFinishesIt() {
        UUID id = create(SagaVersion.CHOREOGRAPHY, "300.00");
        event(id, FRAUD_APPROVED, null);
        event(id, FUNDS_RESERVED, null);
        jdbc.update("UPDATE transfers SET next_retry_at = now() - interval '1 second' WHERE id = ?", id);
        assertEquals(1, saga.retryDueTransfers());
        assertEquals("STALLED_IN_CREDITING", get(id).getReason());

        saga.resolve(id, TransferResolution.Action.ROLLBACK, "funds held too long", TestJwt.OPERATOR);
        assertEquals(TransferStatus.COMPENSATING, get(id).getStatus());
        assertEquals("ReleaseRequested", outbox("transfer.choreography").get(outbox("transfer.choreography").size() - 1));

        event(id, FUNDS_RELEASED, null);
        assertEquals(TransferStatus.FAILED, get(id).getStatus());
    }

    // ============================== v3: RASS ==============================

    @Test
    void v3_lowRisk_speculates_fraudAndReserveTogether_thenOneAtomicSettlement() {
        UUID id = create(SagaVersion.PARALLEL, "1000.00");      // prior p-hat = 0.1 < p* -> SPECULATIVE

        Transfer transfer = get(id);
        assertEquals("SPECULATIVE", transfer.getSagaMode());
        assertEquals(TransferStatus.SCREENING, transfer.getStatus());
        assertEquals("1k-10k|new", transfer.getRiskBucket());
        assertEquals(0, new BigDecimal("0.10000").compareTo(transfer.getRiskEstimate()));
        assertEquals(List.of("CheckFraud"), outbox("fraud.commands"));
        assertEquals(List.of("ReserveFunds"), outbox("account.commands"), "the reservation goes out together with the fraud check");

        reply(id, FUNDS_RESERVED, null);
        assertEquals(TransferStatus.SCREENING, get(id).getStatus());
        reply(id, FRAUD_APPROVED, null);
        assertEquals(TransferStatus.SETTLING, get(id).getStatus());
        assertEquals(List.of("ReserveFunds", "SettleTransfer"), outbox("account.commands"));
        reply(id, SETTLED, null);

        assertEquals(TransferStatus.COMPLETED, get(id).getStatus());
        risk.flush();   // observations are written in batches (saga.v3.stats-flush-ms)
        Map<String, Object> stats = jdbc.queryForMap("SELECT alpha, beta, observations FROM saga_risk_stats WHERE bucket = '1k-10k|new'");
        assertEquals(1.0, (Double) stats.get("alpha"), 1e-9);
        assertEquals(10.0, (Double) stats.get("beta"), 1e-9, "success: β0 + γ·0 + 1");
    }

    @Test
    void v3_speculation_lost_fraudRejectsAfterReserve_compensates_andRiskEstimateGrows() {
        UUID id = create(SagaVersion.PARALLEL, "1000.00");
        reply(id, FUNDS_RESERVED, null);
        reply(id, FRAUD_REJECTED, "FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");

        assertEquals(TransferStatus.COMPENSATING, get(id).getStatus());
        assertEquals(List.of("ReserveFunds", "ReleaseFunds"), outbox("account.commands"));
        reply(id, FUNDS_RELEASED, null);

        Transfer transfer = get(id);
        assertEquals(TransferStatus.REJECTED, transfer.getStatus());
        assertEquals("FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100", transfer.getReason());
        assertTrue(risk.estimate("1k-10k|new") > 0.1, "failure: α grows -> p̂ above the prior");
    }

    @Test
    void v3_highRisk_bucket_runsConservatively_withoutAnyWastedReservation() {
        jdbc.update("INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES ('1k-10k|new', 6, 4, 10, now())");
        UUID id = create(SagaVersion.PARALLEL, "1000.00");

        Transfer transfer = get(id);
        assertEquals("CONSERVATIVE", transfer.getSagaMode());
        assertEquals(TransferStatus.FRAUD_CHECK, transfer.getStatus());
        assertTrue(outbox("account.commands").isEmpty(), "the reservation only after the fraud decision");

        reply(id, FRAUD_REJECTED, "FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");
        assertEquals(TransferStatus.REJECTED, get(id).getStatus());
        assertTrue(outbox("account.commands").isEmpty(), "nothing to compensate");
    }

    @Test
    void v3_review_holdsSpeculativeReservation_untilOperatorDecides() {
        UUID id = create(SagaVersion.PARALLEL, "1000.00");
        reply(id, FUNDS_RESERVED, null);
        reply(id, FRAUD_REVIEW, "FRAUD_REVIEW:LARGE_AMOUNT;score=60");

        Transfer transfer = get(id);
        assertEquals(TransferStatus.MANUAL_REVIEW, transfer.getStatus());
        assertNotNull(transfer.getNextRetryAt(), "the reservation is held no longer than review-hold-timeout");
        assertTrue(transfer.getNextRetryAt().isAfter(Instant.now().plus(Duration.ofHours(23))));

        saga.review(id, ReviewDecision.APPROVE, "checked");
        assertEquals(TransferStatus.SETTLING, get(id).getStatus());
        assertEquals(List.of("ReserveFunds", "SettleTransfer"), outbox("account.commands"));
    }

    @Test
    void v3_estimator_betaBernoulliWithExponentialForgetting() {
        risk.observe("ge50k|new", true);   // α = 1 + 1, β = 9 + 0
        risk.observe("ge50k|new", true);   // α = 1 + 0.99·(2 − 1) + 1 = 2.99, β = 9 + 0.99·0 = 9
        risk.observe("ge50k|new", false);  // α = 1 + 0.99·1.99 = 2.9701, β = 9 + 0 + 1 = 10
        assertEquals(2.9701 / 12.9701, risk.estimate("ge50k|new"), 1e-9, "decisions see observations at once, before they are written");

        risk.flush();
        Map<String, Object> stats = jdbc.queryForMap("SELECT alpha, beta, observations FROM saga_risk_stats WHERE bucket = 'ge50k|new'");
        assertEquals(2.9701, (Double) stats.get("alpha"), 1e-9);
        assertEquals(10.0, (Double) stats.get("beta"), 1e-9);
        assertEquals(3L, stats.get("observations"));
        assertEquals(2.9701 / 12.9701, risk.estimate("ge50k|new"), 1e-9);
    }

    // ============================== version endpoints ==============================

    @Test
    void endpoints_createTransfersOfEachVersion_readThemViaV1() throws Exception {
        for (String[] endpoint : new String[][]{{"/api/v1/transfers", "v1"}, {"/api/v2/transfers", "v2"}, {"/api/v3/transfers", "v3"}}) {
            String body = mvc.perform(post(endpoint[0]).with(TestJwt.client(TestJwt.CLIENT1)).header("Idempotency-Key", "k-" + endpoint[1])
                            .contentType(MediaType.APPLICATION_JSON).content("""
                                    {"sourceAccountId":"%s","destinationAccountId":"%s","amount":{"value":10.00,"currency":"UAH"}}
                                    """.formatted(UUID.randomUUID(), UUID.randomUUID())))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.sagaVersion").value(endpoint[1]))
                    .andReturn().getResponse().getContentAsString();
            String id = JsonPath.read(body, "$.id");
            mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/transfers/{id}", id)
                            .with(TestJwt.client(TestJwt.CLIENT1)))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.sagaVersion").value(endpoint[1]));
        }
        mvc.perform(post("/api/v3/transfers").with(TestJwt.operator()).header("Idempotency-Key", "op")
                .contentType(MediaType.APPLICATION_JSON).content("""
                        {"sourceAccountId":"%s","destinationAccountId":"%s","amount":{"value":10.00,"currency":"UAH"}}
                        """.formatted(UUID.randomUUID(), UUID.randomUUID()))).andExpect(status().isForbidden());
        // the same key for another version is another request
        mvc.perform(post("/api/v2/transfers").with(TestJwt.client(TestJwt.CLIENT1)).header("Idempotency-Key", "k-v1")
                .contentType(MediaType.APPLICATION_JSON).content("""
                        {"sourceAccountId":"%s","destinationAccountId":"%s","amount":{"value":10.00,"currency":"UAH"}}
                        """.formatted(UUID.randomUUID(), UUID.randomUUID()))).andExpect(status().isConflict());
    }
}
