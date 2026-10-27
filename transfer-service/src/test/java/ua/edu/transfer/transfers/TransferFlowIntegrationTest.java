package ua.edu.transfer.transfers;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.dto.ReviewDecision;
import ua.edu.transfer.transfers.exception.ConflictException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.domain.TransferResolution;
import ua.edu.transfer.transfers.saga.HandleResult;
import ua.edu.transfer.common.messaging.ProcessedMessageCleanup;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.transfers.saga.SagaMessageType.*;

/**
 * Приймання, ідемпотентність, обмеження БД і вся логіка саги на реальному PostgreSQL.
 * Kafka тут вимкнена: відповіді учасників подаємо в оркестратор напряму, а що він відправив, читаємо з outbox.
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@AutoConfigureMockMvc
@Testcontainers
class TransferFlowIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /** Перекази створює клієнт: усі запити - від CLIENT1, рішення оператора - явно від operator(). */
    @BeforeEach
    void authenticate() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.client(TestJwt.CLIENT1))).build();
    }
    @Autowired JdbcTemplate jdbc;
    @Autowired TransferRepository transfers;
    @Autowired TransferCommandService commands;
    @Autowired TransferSagaService saga;
    @Autowired ProcessedMessageCleanup cleanup;
    @Autowired io.micrometer.core.instrument.MeterRegistry meters;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE processed_messages, outbox_events, transfer_history, transfers CASCADE");
    }

    // ---------- helpers ----------

    private static CreateTransferRequest request(UUID source, UUID destination, String amount) {
        return new CreateTransferRequest(source, destination,
                new MoneyDto(new BigDecimal(amount), CurrencyCode.UAH), "test");
    }

    private static String json(UUID source, UUID destination, String amount) {
        return """
                {"sourceAccountId":"%s","destinationAccountId":"%s",
                 "amount":{"value":%s,"currency":"UAH"},"description":"test"}
                """.formatted(source, destination, amount);
    }

    private UUID newTransfer() {
        return commands.create(TestJwt.CLIENT1, "key-" + UUID.randomUUID(), request(UUID.randomUUID(), UUID.randomUUID(), "1000.00"))
                .transfer().getId();
    }

    /** Подає в оркестратор відповіді учасників по черзі, кожна з новим messageId. */
    private void drive(UUID id, SagaMessageType... messages) {
        for (SagaMessageType m : messages) {
            assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, m, null), "message " + m);
        }
    }

    private TransferStatus statusOf(UUID id) {
        return transfers.findById(id).orElseThrow().getStatus();
    }

    private List<String> outboxTypes() {
        return jdbc.queryForList("SELECT event_type FROM outbox_events ORDER BY id", String.class);
    }

    private List<String> historyOf(UUID id) {
        return jdbc.queryForList("SELECT to_status FROM transfer_history WHERE transfer_id = ? ORDER BY id",
                String.class, id);
    }

    // ---------- приймання ----------

    @Test
    void create_returns202_andWritesTransferHistoryAndOutboxAtomically() throws Exception {
        UUID source = UUID.randomUUID();
        String response = mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k1")
                        .contentType(MediaType.APPLICATION_JSON).content(json(source, UUID.randomUUID(), "250.50")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("FRAUD_CHECK"))
                .andReturn().getResponse().getContentAsString();
        UUID id = UUID.fromString(JsonPath.read(response, "$.id"));

        assertEquals(List.of("TransferCreated", "CheckFraud"), outboxTypes());
        assertEquals(List.of("FRAUD_CHECK"), historyOf(id));

        Map<String, Object> command = jdbc.queryForMap(
                "SELECT topic, message_key FROM outbox_events WHERE event_type = 'CheckFraud'");
        assertEquals("fraud.commands", command.get("topic"));
        assertEquals(id.toString(), command.get("message_key"));
    }

    @Test
    void sameKeySamePayload_returnsOriginalTransfer_withoutNewSideEffects() throws Exception {
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        String payload = json(source, destination, "100.00");

        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "same")
                .contentType(MediaType.APPLICATION_JSON).content(payload)).andExpect(status().isAccepted());
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "same")
                        .contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"));

        assertEquals(1, transfers.count());
        assertEquals(2, outboxTypes().size(), "повтор не повинен створювати нових повідомлень");
    }

    @Test
    void sameKeyDifferentPayload_returns409() throws Exception {
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                .contentType(MediaType.APPLICATION_JSON).content(json(source, destination, "100.00")))
                .andExpect(status().isAccepted());

        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                        .contentType(MediaType.APPLICATION_JSON).content(json(source, destination, "999.00")))
                .andExpect(status().isConflict());
        assertEquals(1, transfers.count());
    }

    @Test
    void concurrentRequestsWithSameKey_createExactlyOneTransfer() throws Exception {
        int threads = 16;
        CreateTransferRequest request = request(UUID.randomUUID(), UUID.randomUUID(), "10.00");
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<CreateResult>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return commands.create(TestJwt.CLIENT1, "race-key", request);
            }));
        }
        start.countDown();
        long created = 0;
        Set<UUID> ids = new HashSet<>();
        for (Future<CreateResult> f : futures) {
            CreateResult r = f.get(30, TimeUnit.SECONDS);
            if (r.created()) created++;
            ids.add(r.transfer().getId());
        }
        pool.shutdown();

        assertEquals(1, created, "exactly one request must create the transfer");
        assertEquals(1, ids.size(), "everyone must see the same transfer");
        assertEquals(1, transfers.count());
        assertEquals(2, outboxTypes().size());
    }

    @Test
    void invalidRequests_return400() throws Exception {
        UUID same = UUID.randomUUID();
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                .contentType(MediaType.APPLICATION_JSON).content(json(same, same, "10.00")))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "k")
                .contentType(MediaType.APPLICATION_JSON).content(json(UUID.randomUUID(), UUID.randomUUID(), "0")))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/transfers")
                .contentType(MediaType.APPLICATION_JSON).content(json(UUID.randomUUID(), UUID.randomUUID(), "10.00")))
                .andExpect(status().isBadRequest());
        assertEquals(0, transfers.count());
    }

    @Test
    void databaseConstraints_rejectInvalidRows_evenBypassingTheApplication() {
        String sql = """
                INSERT INTO transfers (id, idempotency_key, source_account_id, destination_account_id,
                                       amount, currency, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, now(), now())
                """;
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update(sql, UUID.randomUUID(), "c1", a, b, new BigDecimal("-1"), "UAH", "FRAUD_CHECK"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update(sql, UUID.randomUUID(), "c2", a, b, new BigDecimal("1"), "UAH", "BOGUS"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update(sql, UUID.randomUUID(), "c3", a, a, new BigDecimal("1"), "UAH", "FRAUD_CHECK"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update(sql, UUID.randomUUID(), "c4", a, b, new BigDecimal("1"), "XXX", "FRAUD_CHECK"));
    }

    // ---------- запити ----------

    @Test
    void list_filtersPaginatesAndSorts() throws Exception {
        UUID source = UUID.randomUUID();
        for (int i = 1; i <= 5; i++) {
            commands.create(TestJwt.CLIENT1, "list-" + i, request(source, UUID.randomUUID(), i + ".00"));
        }
        commands.create(TestJwt.CLIENT1, "list-other", request(UUID.randomUUID(), UUID.randomUUID(), "99.00"));

        mvc.perform(get("/api/v1/transfers?sourceAccountId={s}&size=2&page=0&sort=amount,asc", source))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(5))
                .andExpect(jsonPath("$.totalPages").value(3))
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.content[0].amount.value").value(1.0));

        mvc.perform(get("/api/v1/transfers?status=FRAUD_CHECK")).andExpect(jsonPath("$.totalElements").value(6));
        mvc.perform(get("/api/v1/transfers?status=COMPLETED")).andExpect(jsonPath("$.totalElements").value(0));
    }

    @Test
    void list_invalidParametersReturn400_andSizeIsCapped() throws Exception {
        mvc.perform(get("/api/v1/transfers?sort=idempotencyKey,asc")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/transfers?status=NOPE")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/transfers?from=2026-10-02T00:00:00Z&to=2026-10-01T00:00:00Z"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/transfers?size=100000"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.size").value(100));
    }

    @Test
    void getAndHistory_unknownId_return404() throws Exception {
        mvc.perform(get("/api/v1/transfers/{id}", UUID.randomUUID())).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/transfers/{id}/history", UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    void openApiDocs_areAvailable() throws Exception {
        mvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/api/v1/transfers']").exists());
    }

    // ---------- сага ----------

    @Test
    void saga_happyPath_walksAllSteps_andEmitsCommandsInOrder() {
        UUID id = newTransfer();

        drive(id, FRAUD_APPROVED, FUNDS_RESERVED, CREDITED, DEBITED);

        assertEquals(TransferStatus.COMPLETED, statusOf(id));
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPLETING", "COMPLETED"), historyOf(id));
        assertEquals(List.of("TransferCreated", "CheckFraud", "ReserveFunds", "CreditBeneficiary",
                "ConfirmDebit", "TransferCompleted"), outboxTypes());
        assertNull(transfers.findById(id).orElseThrow().getNextRetryAt(), "завершений переказ не очікує відповідей");
    }

    @Test
    void saga_commandsAreRoutedToTheRightAccountsAndTopics() {
        Transfer t = commands.create(TestJwt.CLIENT1, "route", request(UUID.randomUUID(), UUID.randomUUID(), "10.00")).transfer();
        drive(t.getId(), FRAUD_APPROVED, FUNDS_RESERVED);

        Map<String, Object> reserve = jdbc.queryForMap(
                "SELECT topic, message_key FROM outbox_events WHERE event_type = 'ReserveFunds'");
        Map<String, Object> credit = jdbc.queryForMap(
                "SELECT topic, message_key FROM outbox_events WHERE event_type = 'CreditBeneficiary'");
        assertEquals("account.commands", reserve.get("topic"));
        assertEquals(t.getSourceAccountId().toString(), reserve.get("message_key"));
        assertEquals(t.getDestinationAccountId().toString(), credit.get("message_key"));
    }

    @Test
    void saga_creditFailure_compensatesAndKeepsOriginalReason() {
        UUID id = newTransfer();

        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, CREDIT_FAILED, "BENEFICIARY_BLOCKED"));
        assertEquals(TransferStatus.COMPENSATING, statusOf(id));
        assertTrue(outboxTypes().contains("ReleaseFunds"));

        drive(id, FUNDS_RELEASED);
        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.FAILED, t.getStatus());
        assertEquals("BENEFICIARY_BLOCKED", t.getReason());
        assertEquals("TransferFailed", outboxTypes().get(outboxTypes().size() - 1));
    }

    @Test
    void saga_recordsTransitionCounters_andDurationOfFinishedSaga() {
        double completedBefore = meters.counter("bank.transfer.transitions", "from", "COMPLETING", "to", "COMPLETED", "saga_version", "v1", "saga_mode", "none").count();
        long durationsBefore = meters.timer("bank.transfer.saga.duration", "status", "COMPLETED", "saga_version", "v1", "saga_mode", "none").count();
        UUID id = newTransfer();

        drive(id, FRAUD_APPROVED, FUNDS_RESERVED, CREDITED, DEBITED);

        assertEquals(completedBefore + 1,
                meters.counter("bank.transfer.transitions", "from", "COMPLETING", "to", "COMPLETED", "saga_version", "v1", "saga_mode", "none").count());
        assertEquals(durationsBefore + 1, meters.timer("bank.transfer.saga.duration", "status", "COMPLETED", "saga_version", "v1", "saga_mode", "none").count());
        assertTrue(meters.counter("bank.transfer.transitions", "from", "FRAUD_CHECK", "to", "RESERVING", "saga_version", "v1", "saga_mode", "none").count() >= 1);
    }

    @Test
    void saga_debitFailed_stopsInActionRequired_withVisibleReason() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED, CREDITED);

        assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, DEBIT_FAILED, "NO_RESERVATION"));

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.ACTION_REQUIRED, t.getStatus());
        assertEquals("DEBIT_FAILED:NO_RESERVATION", t.getReason());
        assertNull(t.getNextRetryAt(), "кінцевий стан: сканер таймаутів його не чіпає");
        assertEquals("TransferActionRequired", outboxTypes().get(outboxTypes().size() - 1));
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPLETING", "ACTION_REQUIRED"), historyOf(id));
    }

    @Test
    void saga_releaseFailed_duringCompensation_stopsInActionRequired() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        saga.handle(UUID.randomUUID(), id, CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");

        assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, RELEASE_FAILED, "DEBIT_ALREADY_CONFIRMED"));

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.ACTION_REQUIRED, t.getStatus());
        assertEquals("RELEASE_FAILED:DEBIT_ALREADY_CONFIRMED", t.getReason());
    }

    @Test
    void outboxLag_isExposedAsGauges() {
        newTransfer(); // CheckFraud у outbox, publisher у тесті вимкнений

        assertTrue(meters.get("bank.outbox.pending").gauge().value() >= 1);
        assertTrue(meters.get("bank.outbox.oldest.age").gauge().value() >= 0);
    }

    @Test
    void saga_rejections_doNotCompensate() {
        UUID byFraud = newTransfer();
        drive(byFraud, FRAUD_REJECTED);
        assertEquals(TransferStatus.REJECTED, statusOf(byFraud));

        UUID byFunds = newTransfer();
        drive(byFunds, FRAUD_APPROVED, RESERVE_FAILED);
        assertEquals(TransferStatus.REJECTED, statusOf(byFunds));

        assertFalse(outboxTypes().contains("ReleaseFunds"), "резерву не було, знімати нічого");
    }

    @Test
    void duplicateMessage_isSkipped_unexpectedMessageIsIgnored() {
        UUID id = newTransfer();
        UUID messageId = UUID.randomUUID();

        assertEquals(HandleResult.APPLIED, saga.handle(messageId, id, FRAUD_APPROVED, null));
        int outboxAfterFirst = outboxTypes().size();

        // той самий messageId: відсікає таблиця processed_messages
        assertEquals(HandleResult.DUPLICATE, saga.handle(messageId, id, FRAUD_APPROVED, null));
        // новий messageId, але повідомлення не очікується в цьому стані: відсікає машина станів
        assertEquals(HandleResult.IGNORED, saga.handle(UUID.randomUUID(), id, FRAUD_APPROVED, null));
        assertEquals(HandleResult.IGNORED, saga.handle(UUID.randomUUID(), id, DEBITED, null));
        assertEquals(HandleResult.UNKNOWN_TRANSFER, saga.handle(UUID.randomUUID(), UUID.randomUUID(), CREDITED, null));

        assertEquals(TransferStatus.RESERVING, statusOf(id));
        assertEquals(outboxAfterFirst, outboxTypes().size(), "дублікати не повинні породжувати повідомлень");
        assertEquals(List.of("FRAUD_CHECK", "RESERVING"), historyOf(id));
    }

    @Test
    void manualReview_operatorApproves_sagaContinues_andWrongStateIsRejected() {
        UUID id = newTransfer();
        drive(id, FRAUD_REVIEW);
        assertEquals(TransferStatus.MANUAL_REVIEW, statusOf(id));
        assertNull(transfers.findById(id).orElseThrow().getNextRetryAt(), "ручна перевірка не підпадає під таймаути");

        Transfer approved = saga.review(id, ReviewDecision.APPROVE, "ok");
        assertEquals(TransferStatus.RESERVING, approved.getStatus());
        assertTrue(outboxTypes().contains("ReserveFunds"));

        assertThrows(ConflictException.class, () -> saga.review(id, ReviewDecision.APPROVE, null));
    }

    @Test
    void manualReview_operatorRejects() {
        UUID id = newTransfer();
        drive(id, FRAUD_REVIEW);

        Transfer rejected = saga.review(id, ReviewDecision.REJECT, "suspicious");
        assertEquals(TransferStatus.REJECTED, rejected.getStatus());
        assertEquals("suspicious", rejected.getReason());
    }

    // ---------- таймаути та ескалація ----------

    private void makeDue(UUID id) {
        jdbc.update("UPDATE transfers SET next_retry_at = now() - interval '1 second' WHERE id = ?", id);
    }

    @Test
    void timeout_resendsSameCommand_withSameCommandId() {
        UUID id = newTransfer();
        makeDue(id);

        assertEquals(1, saga.retryDueTransfers());

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(1, t.getAttempts());
        assertEquals(TransferStatus.FRAUD_CHECK, t.getStatus());
        assertTrue(t.getNextRetryAt().isAfter(java.time.Instant.now()), "наступна перевірка в майбутньому");

        List<String> payloads = jdbc.queryForList(
                "SELECT payload FROM outbox_events WHERE event_type = 'CheckFraud' ORDER BY id", String.class);
        assertEquals(2, payloads.size());
        assertEquals(JsonPath.<String>read(payloads.get(0), "$.commandId"), JsonPath.<String>read(payloads.get(1), "$.commandId"),
                "повтор несе той самий commandId, тож учасник його дедуплікує");
        assertEquals(1, (int) JsonPath.<Integer>read(payloads.get(1), "$.attempt"));
    }

    @Test
    void timeout_notDueYet_isNotTouched() {
        newTransfer();
        assertEquals(0, saga.retryDueTransfers());
    }

    private void exhaust(UUID id) {
        jdbc.update("UPDATE transfers SET attempts = 5, next_retry_at = now() - interval '1 second' WHERE id = ?", id);
        assertEquals(1, saga.retryDueTransfers());
    }

    @Test
    void escalation_fraudUnavailable_fallsBackToManualReview() {
        UUID id = newTransfer();
        exhaust(id);

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.MANUAL_REVIEW, t.getStatus());
        assertEquals("FRAUD_UNAVAILABLE", t.getReason());
    }

    @Test
    void escalation_reserveTimeout_releasesFunds() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED);
        exhaust(id);

        assertEquals(TransferStatus.COMPENSATING, statusOf(id));
        assertTrue(outboxTypes().contains("ReleaseFunds"));
    }

    @Test
    void escalation_unconfirmedCredit_isNotRolledBack_butHandedToOperator() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        exhaust(id);

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.ACTION_REQUIRED, t.getStatus());
        assertEquals("CREDITING_UNCONFIRMED", t.getReason());
        assertFalse(outboxTypes().contains("ReleaseFunds"), "результат зарахування невідомий: резерв не знімаємо");
        assertEquals("TransferActionRequired", outboxTypes().get(outboxTypes().size() - 1));
        assertNull(t.getNextRetryAt());
    }

    @Test
    void processedMessages_olderThanRetention_arePurged() {
        UUID old = UUID.randomUUID();
        UUID fresh = UUID.randomUUID();
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '8 days')", old);
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '1 day')", fresh);

        assertEquals(1, cleanup.purge()); // retention за замовчуванням - 7 днів
        assertEquals(List.of(fresh), jdbc.queryForList(
                "SELECT message_id FROM processed_messages WHERE consumer = 'test'", UUID.class));
    }

    // ---------- ручне розв'язання ACTION_REQUIRED ----------

    private List<String> commandIds(String commandType) {
        return jdbc.queryForList("SELECT payload FROM outbox_events WHERE event_type = ? ORDER BY id", String.class, commandType)
                .stream().map(p -> (String) com.jayway.jsonpath.JsonPath.read(p, "$.commandId")).toList();
    }

    @Test
    void resolution_complete_rerunsCreditAndDebit_withNewCommandIds_andIsAudited() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        exhaust(id);                                                    // CREDITING_UNCONFIRMED
        assertEquals(TransferStatus.ACTION_REQUIRED, statusOf(id));

        saga.resolve(id, TransferResolution.Action.COMPLETE, "credit confirmed in account-service", TestJwt.OPERATOR);

        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.CREDITING, t.getStatus());
        assertEquals("MANUAL_COMPLETE", t.getReason());
        assertNotNull(t.getNextRetryAt(), "знову чекаємо відповіді учасника з таймаутом");
        List<String> credits = commandIds("CreditBeneficiary");
        assertEquals(2, credits.size());
        assertNotEquals(credits.get(0), credits.get(1), "новий раунд - новий commandId, інакше учасник відкине як дублікат");

        drive(id, CREDITED, DEBITED);
        assertEquals(TransferStatus.COMPLETED, statusOf(id));
        assertEquals(List.of("FRAUD_CHECK", "RESERVING", "CREDITING", "ACTION_REQUIRED", "CREDITING", "COMPLETING", "COMPLETED"),
                historyOf(id));
        List<TransferResolution> audit = saga.resolutions(id);
        assertEquals(1, audit.size());
        assertEquals(TransferResolution.Action.COMPLETE, audit.get(0).getAction());
        assertEquals(TestJwt.OPERATOR, audit.get(0).getOperatorId());
        assertEquals("CREDITING_UNCONFIRMED", audit.get(0).getFromReason());
    }

    @Test
    void resolution_rollback_releasesReservation_thenFailsWithManualReason() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        exhaust(id);

        saga.resolve(id, TransferResolution.Action.ROLLBACK, "credit never happened", TestJwt.OPERATOR);
        assertEquals(TransferStatus.COMPENSATING, statusOf(id));
        assertEquals(1, commandIds("ReleaseFunds").size(), "ReleaseFunds нового раунду");

        drive(id, FUNDS_RELEASED);
        Transfer t = transfers.findById(id).orElseThrow();
        assertEquals(TransferStatus.FAILED, t.getStatus());
        assertEquals("MANUAL_ROLLBACK", t.getReason());
    }

    @Test
    void resolution_whenParticipantRefuses_returnsToActionRequired() {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED, FUNDS_RESERVED);
        exhaust(id);
        saga.resolve(id, TransferResolution.Action.ROLLBACK, "try rollback", TestJwt.OPERATOR);

        // account-service: отримувачу вже зараховано -> відкат небезпечний
        assertEquals(HandleResult.APPLIED, saga.handle(UUID.randomUUID(), id, RELEASE_FAILED, "CREDIT_ALREADY_BOOKED"));

        assertEquals(TransferStatus.ACTION_REQUIRED, statusOf(id));
        assertEquals("RELEASE_FAILED:CREDIT_ALREADY_BOOKED", transfers.findById(id).orElseThrow().getReason());
    }

    @Test
    void resolution_isPossibleOnlyInActionRequired() {
        UUID id = newTransfer();

        assertThrows(ConflictException.class,
                () -> saga.resolve(id, TransferResolution.Action.COMPLETE, "x", TestJwt.OPERATOR));
        assertEquals(TransferStatus.FRAUD_CHECK, statusOf(id));
        assertTrue(saga.resolutions(id).isEmpty());
    }

    @Test
    void history_endpointReturnsSagaTrail() throws Exception {
        UUID id = newTransfer();
        drive(id, FRAUD_APPROVED);

        mvc.perform(get("/api/v1/transfers/{id}/history", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].to").value("FRAUD_CHECK"))
                .andExpect(jsonPath("$[1].from").value("FRAUD_CHECK"))
                .andExpect(jsonPath("$[1].to").value("RESERVING"));
    }
}
