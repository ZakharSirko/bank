package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.CreditFolder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.CLIENT2;
import static ua.edu.transfer.account.TestJwt.operator;

/**
 * Batch processing of saga commands (one transaction per batch) on real PostgreSQL: several commands of one account in a
 * batch, a poison record, redelivery of a batch, and no deadlocks between batches of different partitions.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT", "app.saga.batch.max-distinct-accounts=0"})
@Testcontainers
class AccountBatchIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper mapper;
    @Autowired AccountCommandListener listener;
    @Autowired BatchProcessing batch;
    @Autowired AccountCommandHandler handler;
    @Autowired CreditFolder folder;
    MockMvc mvc;

    UUID source;
    UUID beneficiary;
    UUID beneficiary2;
    long offset;

    @BeforeEach
    void setUp() throws Exception {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
        jdbc.execute("TRUNCATE deposits, processed_messages, outbox_events, ledger_entries, fund_reservations, accounts CASCADE");
        source = account(CLIENT1);
        beneficiary = account(CLIENT2);
        beneficiary2 = account(CLIENT2);
        mvc.perform(post("/api/v1/accounts/{id}/deposits", source).with(operator()).header("Idempotency-Key", "d1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":1000.00,\"currency\":\"UAH\"}"))
                .andExpect(status().isCreated());
    }

    @Test
    void commandsOfOneAccount_inOneBatch_areAppliedInOrder_inOneTransaction() throws Exception {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();
        listener.onCommands(List.of(
                record(command("ReserveFunds", t1, source, beneficiary)),
                record(command("ReserveFunds", t2, source, beneficiary)),
                record(command("SettleTransfer", t1, source, beneficiary)),       // v3: settle T1
                record(command("ReleaseFunds", t2, source, beneficiary)),         // compensate T2
                record(command("ReserveFunds", t3, source, beneficiary2)),
                record(command("CreditBeneficiary", t3, beneficiary2, beneficiary2)), // v1: T3 to the end
                record(command("ConfirmDebit", t3, source, beneficiary2))));

        assertThat(replies()).containsExactly("FundsReserved", "FundsReserved", "Settled", "FundsReleased",
                "FundsReserved", "Credited", "Debited");
        folder.foldAll();                                 // DEFERRED: fold the credits into balances (DIRECT: nothing to fold)
        assertThat(balance(source)).isEqualByComparingTo("800.00");
        assertThat(reserved(source)).isEqualByComparingTo("0");
        assertThat(balance(beneficiary)).isEqualByComparingTo("100.00");
        assertThat(balance(beneficiary2)).isEqualByComparingTo("100.00");
        assertThat(jdbc.queryForList("SELECT status FROM fund_reservations ORDER BY created_at", String.class))
                .containsExactly("CONFIRMED", "RELEASED", "CONFIRMED");
        // all records of the batch in one transaction (one commit); with an account budget, one per sub-batch
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT xmin::text) FROM processed_messages", Integer.class))
                .isEqualTo(expectedTransactionsOfTheMixedBatch());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_messages", Integer.class)).isEqualTo(7);
    }

    /** How many transactions the batch above takes: one without an account budget. */
    int expectedTransactionsOfTheMixedBatch() {
        return 1;
    }

    @Test
    void poisonRecord_commitsTheRecordsBeforeIt_andReportsItsIndex() throws Exception {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        List<ConsumerRecord<String, String>> records = List.of(
                record(command("ReserveFunds", t1, source, beneficiary)),
                new ConsumerRecord<>("account.commands", 0, offset++, source.toString(), "{not json"),
                record(command("ReserveFunds", t2, source, beneficiary)));

        BatchListenerFailedException failure = catchThrowableOfType(() -> listener.onCommands(records),
                BatchListenerFailedException.class);

        assertThat(failure.getIndex()).isEqualTo(1);
        assertThat(jdbc.queryForList("SELECT transfer_id FROM fund_reservations", UUID.class)).containsExactly(t1);
        assertThat(reserved(source)).isEqualByComparingTo("100.00");
        assertThat(replies()).containsExactly("FundsReserved");
    }

    @Test
    void redeliveredBatch_isAppliedOnce() throws Exception {
        UUID t1 = UUID.randomUUID();
        List<ConsumerRecord<String, String>> records = List.of(
                record(command("ReserveFunds", t1, source, beneficiary)),
                record(command("SettleTransfer", t1, source, beneficiary)));

        listener.onCommands(records);
        listener.onCommands(records);                     // redelivery after a failure before the offset commit
        folder.foldAll();

        assertThat(balance(source)).isEqualByComparingTo("900.00");
        assertThat(balance(beneficiary)).isEqualByComparingTo("100.00");
        assertThat(replies()).containsExactly("FundsReserved", "Settled");
    }

    /**
     * A batch of credits (beneficiary partition) and a batch of releases (sender partition) with the same transfers in
     * reverse order. Both hold the first row and go for the second: with rows locked up front the batches wait for each
     * other instead of deadlocking.
     */
    @Test
    void creditAndReleaseBatches_withTheSameTransfers_doNotDeadlock() throws Exception {
        int handled = crossBatches(listener::lockRows);
        assertThat(handled).as("each record processed exactly once: no batch rolled back").isEqualTo(4);
        assertConsistent();
    }

    /** Control: without up-front locking the same batches deadlock and PostgreSQL rolls one back. */
    @Test
    void withoutOrderedPreLocking_theSameBatchesDeadlock() throws Exception {
        int handled = crossBatches(records -> { });
        assertThat(handled).as("one batch rolled back (deadlock) and retried record by record").isGreaterThan(4);
        assertConsistent();
    }

    private int crossBatches(BatchProcessing.BatchLock lock) throws Exception {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        handler.handle(command("ReserveFunds", t1, source, beneficiary));
        handler.handle(command("ReserveFunds", t2, source, beneficiary2));
        List<ConsumerRecord<String, String>> credits = List.of(
                record(command("CreditBeneficiary", t1, beneficiary, beneficiary), 0),
                record(command("CreditBeneficiary", t2, beneficiary2, beneficiary2), 1));
        List<ConsumerRecord<String, String>> releases = List.of(
                record(command("ReleaseFunds", t2, source, beneficiary2), 0),
                record(command("ReleaseFunds", t1, source, beneficiary), 1));

        AtomicInteger handled = new AtomicInteger();
        CountDownLatch bothHoldTheirFirstRows = new CountDownLatch(2);
        BatchProcessing.RecordHandler recordHandler = record -> {
            listener.onCommand(record);
            handled.incrementAndGet();
            if (record.offset() == 0) {
                bothHoldTheirFirstRows.countDown();
                bothHoldTheirFirstRows.await(1500, TimeUnit.MILLISECONDS);
            }
        };
        CompletableFuture<Void> creditsRun = CompletableFuture.runAsync(() -> batch.process(credits, lock, recordHandler));
        CompletableFuture<Void> releasesRun = CompletableFuture.runAsync(() -> batch.process(releases, lock, recordHandler));
        creditsRun.get(30, TimeUnit.SECONDS);
        releasesRun.get(30, TimeUnit.SECONDS);
        return handled.get();
    }

    /** No transfer got both a credit and a release; no money appeared or disappeared. */
    private void assertConsistent() {
        for (UUID transferId : jdbc.queryForList("SELECT transfer_id FROM fund_reservations", UUID.class)) {
            boolean credited = jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'",
                    Integer.class, transferId) > 0;
            String status = jdbc.queryForObject("SELECT status FROM fund_reservations WHERE transfer_id = ?", String.class, transferId);
            assertThat(credited && "RELEASED".equals(status)).as("transfer %s: credited=%s, reservation=%s", transferId, credited, status)
                    .isFalse();
        }
        BigDecimal reservedSum = jdbc.queryForObject(
                "SELECT coalesce(sum(amount), 0) FROM fund_reservations WHERE account_id = ? AND status = 'RESERVED'",
                BigDecimal.class, source);
        assertThat(reserved(source)).isEqualByComparingTo(reservedSum);
    }

    private List<String> replies() {
        return jdbc.queryForList("SELECT event_type FROM outbox_events WHERE topic = 'account.replies' ORDER BY id", String.class);
    }

    private BigDecimal balance(UUID id) {
        return jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, id);
    }

    private BigDecimal reserved(UUID id) {
        return jdbc.queryForObject("SELECT reserved FROM accounts WHERE id = ?", BigDecimal.class, id);
    }

    private AccountCommand command(String type, UUID transfer, UUID account, UUID destination) {
        return new AccountCommand(UUID.randomUUID(), type, transfer, account, source, destination,
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private ConsumerRecord<String, String> record(AccountCommand command) throws Exception {
        return record(command, offset++);
    }

    private ConsumerRecord<String, String> record(AccountCommand command, long recordOffset) throws Exception {
        return new ConsumerRecord<>("account.commands", 0, recordOffset, command.accountId().toString(),
                mapper.writeValueAsString(command));
    }

    private UUID account(UUID owner) throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"Main\"}".formatted(owner)))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return UUID.fromString(JsonPath.read(body, "$.id"));
    }
}
