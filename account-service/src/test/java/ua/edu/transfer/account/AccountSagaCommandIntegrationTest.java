package ua.edu.transfer.account;

import com.jayway.jsonpath.JsonPath;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.outbox.OutboxEvent;
import ua.edu.transfer.account.outbox.OutboxEventRepository;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.common.messaging.ProcessedMessageCleanup;
import ua.edu.transfer.account.saga.CommandResult;
import ua.edu.transfer.account.service.AccountService;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Account service as a saga participant: account.commands -> balance/reservation/ledger in PostgreSQL -> replies on
 * account.replies and bookings on transaction.events via the outbox. Command format as CommandMessage of transfer-service
 * (commandId = UUID(transferId + ":" + command type)).
 */
@SpringBootTest(properties = {"outbox.publisher.poll-interval-ms=100", "app.credits.mode=DIRECT",
        "app.kafka.listener-concurrency.credits=3"})
@Testcontainers
class AccountSagaCommandIntegrationTest {

    private static final Duration WAIT = Duration.ofSeconds(30);

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired KafkaListenerEndpointRegistry listeners;
    @Autowired ua.edu.transfer.account.service.StaleReservations staleReservations;
    @Autowired io.micrometer.core.instrument.MeterRegistry meters;
    @Autowired TopicProperties topics;
    @Autowired JdbcTemplate jdbc;
    @Autowired AccountRepository accounts;
    @Autowired LedgerEntryRepository ledger;
    @Autowired OutboxEventRepository outbox;
    @Autowired AccountService accountService;
    @Autowired AccountCommandHandler handler;
    @Autowired CacheManager cacheManager;
    @Autowired ProcessedMessageCleanup cleanup;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE processed_messages, outbox_events, ledger_entries, fund_reservations, accounts CASCADE");
        cacheManager.getCache("accounts").clear();
    }

    // ---------- end to end through Kafka ----------

    @Test
    void fullSaga_viaKafka_movesMoney_andPublishesBookingsForHistory() throws Exception {
        Account source = account(CurrencyCode.UAH, "1000.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();

        send(command(transfer, "ReserveFunds", source.getId(), source, destination, "300.00", "UAH"));
        assertEquals("FundsReserved", JsonPath.read(awaitReplies(transfer, 1).get(0).value(), "$.eventType"));
        assertBalance(source.getId(), "1000.00", "300.00");

        send(command(transfer, "CreditBeneficiary", destination.getId(), source, destination, "300.00", "UAH"));
        assertEquals("Credited", JsonPath.read(awaitReplies(transfer, 2).get(1).value(), "$.eventType"));
        assertBalance(destination.getId(), "300.00", "0");

        send(command(transfer, "ConfirmDebit", source.getId(), source, destination, "300.00", "UAH"));
        ConsumerRecord<String, String> debited = awaitReplies(transfer, 3).get(2);
        assertEquals("Debited", JsonPath.read(debited.value(), "$.eventType"));
        assertEquals(transfer.toString(), debited.key(), "account.replies key = transferId");
        assertEquals(transfer.toString(), JsonPath.read(debited.value(), "$.transferId"));
        assertBalance(source.getId(), "700.00", "0");

        // ledger: two bookings, one per account
        List<LedgerEntry> entries = ledger.findByTransferIdOrderById(transfer);
        assertEquals(List.of(LedgerEntry.Direction.CREDIT, LedgerEntry.Direction.DEBIT),
                entries.stream().map(LedgerEntry::getDirection).toList());

        // transaction.events: the IngestTransactionRequest format of transaction-service
        List<ConsumerRecord<String, String>> bookings = awaitRecords(topics.transactionEvents(), transfer, 2);
        ConsumerRecord<String, String> debit = bookings.stream()
                .filter(record -> "DEBIT".equals(JsonPath.read(record.value(), "$.direction"))).findFirst().orElseThrow();
        assertEquals(source.getId().toString(), debit.key(), "transaction.events key = accountId");
        assertEquals(source.getId().toString(), JsonPath.read(debit.value(), "$.accountId"));
        assertEquals(0, new BigDecimal("300").compareTo(
                new BigDecimal(JsonPath.read(debit.value(), "$.amount.value").toString())));
        assertEquals("UAH", JsonPath.read(debit.value(), "$.amount.currency"));
        assertEquals("TRANSFER", JsonPath.read(debit.value(), "$.category"));
        assertEquals(destination.getIban(), JsonPath.read(debit.value(), "$.counterparty.iban"));
        assertEquals(source.getOwnerId().toString(), JsonPath.read(debit.value(), "$.ownerId"),
                "transaction-service checks client access by the account owner");
        assertNotNull(JsonPath.read(debit.value(), "$.eventId"));
        assertNotNull(JsonPath.read(debit.value(), "$.bookedAt"));
    }

    @Test
    void redeliveredCommand_isAppliedOnce_andAnsweredOnce() throws Exception {
        Account source = account(CurrencyCode.UAH, "1000.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        String reserve = command(transfer, "ReserveFunds", source.getId(), source, destination, "250.00", "UAH");

        send(reserve);
        send(reserve); // redelivery: the same commandId

        awaitReplies(transfer, 1);
        Thread.sleep(2_000); // give the duplicate a chance to be (wrongly) processed
        assertEquals(1, awaitReplies(transfer, 1).size());
        assertBalance(source.getId(), "1000.00", "250.00");
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM processed_messages", Integer.class));
    }

    /**
     * An orchestrator retry (the same command, after its step timeout) whose first reply was lost downstream: the
     * original reply is published again, under the same id; the command is still applied once.
     */
    @Test
    void retriedCommand_afterTheReplyWentOut_isAnsweredAgain_withTheSameReply() throws Exception {
        Account source = account(CurrencyCode.UAH, "1000.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        String reserve = command(transfer, "ReserveFunds", source.getId(), source, destination, "250.00", "UAH");

        send(reserve);
        String firstId = JsonPath.read(awaitReplies(transfer, 1).get(0).value(), "$.eventId");
        // the reply went out a while ago (older than app.saga.resend-reply-after)
        jdbc.update("UPDATE outbox_events SET published_at = now() - interval '1 minute' WHERE event_id = ?::uuid", firstId);
        send(reserve); // the retry

        List<ConsumerRecord<String, String>> replies = awaitReplies(transfer, 2);
        assertEquals(2, replies.size());
        assertEquals(firstId, JsonPath.read(replies.get(1).value(), "$.eventId"));
        assertBalance(source.getId(), "1000.00", "250.00");
    }

    /** A reservation held past app.reservations.stale-after is counted and listed for the operator, not released. */
    @Test
    void staleReservation_isCountedAndListed_notReleased() {
        Account source = account(CurrencyCode.UAH, "1000.00", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));
        jdbc.update("UPDATE fund_reservations SET created_at = now() - interval '2 hours' WHERE transfer_id = ?", transfer);

        staleReservations.refresh();
        assertTrue(staleReservations.list(1000).stream().anyMatch(stale -> stale.transferId().equals(transfer)));
        assertTrue(meters.get("bank.reservations.stale").gauge().value() >= 1);
        assertBalance(source.getId(), "1000.00", "100.00");
    }

    // ---------- business rules (handler called directly) ----------

    @Test
    void reserve_isRejected_whenFundsInsufficient_orAccountInvalid() {
        Account poor = account(CurrencyCode.UAH, "100.00", null);
        Account usd = account(CurrencyCode.USD, "1000.00", null);
        Account blocked = account(CurrencyCode.UAH, "1000.00", null);
        Account limited = account(CurrencyCode.UAH, "1000.00", "200.00");
        accountService.changeStatus(blocked.getId(), AccountStatus.BLOCKED);

        assertRejected(reserve(poor, "100.01", "UAH"), "INSUFFICIENT_FUNDS");
        assertRejected(reserve(usd, "10.00", "UAH"), "CURRENCY_MISMATCH");
        assertRejected(reserve(blocked, "10.00", "UAH"), "ACCOUNT_NOT_ACTIVE");
        assertRejected(handler.handle(cmd(UUID.randomUUID(), "ReserveFunds", UUID.randomUUID(), "1.00", "UAH")),
                "ACCOUNT_NOT_FOUND");

        // the daily limit counts amounts already held
        assertEquals("FundsReserved", reserve(limited, "150.00", "UAH").reply());
        assertRejected(reserve(limited, "60.00", "UAH"), "DAILY_LIMIT_EXCEEDED");

        assertBalance(poor.getId(), "100.00", "0");
        assertBalance(limited.getId(), "1000.00", "150.00");
        assertEquals(List.of("ReserveFailed", "ReserveFailed", "ReserveFailed", "ReserveFailed",
                "FundsReserved", "ReserveFailed"), replyTypesInOutbox());
    }

    @Test
    void reserve_isRejected_whenInitiatorDoesNotOwnSourceAccount() {
        Account victim = account(CurrencyCode.UAH, "1000.00", null);
        UUID attacker = UUID.randomUUID();
        UUID transfer = UUID.randomUUID();

        CommandResult foreign = handler.handle(new AccountCommand(commandId(transfer, "ReserveFunds"), "ReserveFunds",
                transfer, victim.getId(), victim.getId(), UUID.randomUUID(),
                new AccountCommand.Amount(new BigDecimal("500.00"), CurrencyCode.UAH), 0, Instant.now(), attacker));
        UUID own = UUID.randomUUID();
        CommandResult owner = handler.handle(new AccountCommand(commandId(own, "ReserveFunds"), "ReserveFunds",
                own, victim.getId(), victim.getId(), UUID.randomUUID(),
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(),
                victim.getOwnerId()));

        // someone else's account is refused like a missing one: the code does not reveal that it exists
        assertRejected(foreign, "ACCOUNT_NOT_FOUND");
        assertEquals("FundsReserved", owner.reply());
        assertBalance(victim.getId(), "1000.00", "100.00");
    }

    @Test
    void credit_isRejected_forInactiveBeneficiary() {
        Account closed = account(CurrencyCode.UAH, "0", null);
        accountService.close(closed.getId());

        CommandResult result = handler.handle(cmd(UUID.randomUUID(), "CreditBeneficiary", closed.getId(), "10.00", "UAH"));

        assertEquals("CreditFailed", result.reply());
        assertEquals("BENEFICIARY_NOT_ACTIVE", result.reason());
        assertBalance(closed.getId(), "0", "0");
    }

    @Test
    void compensation_releasesReservation_withoutTouchingBalance() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        UUID transfer = UUID.randomUUID();

        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "200.00", "UAH"));
        assertBalance(source.getId(), "500.00", "200.00");

        CommandResult released = handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "200.00", "UAH"));
        CommandResult again = handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "200.00", "UAH"));

        assertEquals("FundsReleased", released.reply());
        assertEquals(CommandResult.Status.DUPLICATE, again.status());
        assertBalance(source.getId(), "500.00", "0");
        assertTrue(ledger.findByTransferIdOrderById(transfer).isEmpty(), "no money moved -> no ledger entries");
    }

    @Test
    void releaseBeforeReserve_leavesTombstone_soLateReserveIsRefused() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        UUID transfer = UUID.randomUUID();

        assertEquals("FundsReleased",
                handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "100.00", "UAH")).reply());
        CommandResult lateReserve = handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));

        assertRejected(lateReserve, "RESERVATION_CANCELLED");
        assertBalance(source.getId(), "500.00", "0");
    }

    @Test
    void confirmDebit_withoutReservation_isAnsweredWithDebitFailed() {
        Account source = account(CurrencyCode.UAH, "500.00", null);

        CommandResult result = handler.handle(cmd(UUID.randomUUID(), "ConfirmDebit", source.getId(), "100.00", "UAH"));

        assertEquals("DebitFailed", result.reply());
        assertEquals("NO_RESERVATION", result.reason());
        assertEquals(List.of("DebitFailed"), replyTypesInOutbox());
        assertBalance(source.getId(), "500.00", "0");
    }

    @Test
    void confirmDebit_afterReservationWasReleased_isAnsweredWithDebitFailed() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));
        handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "100.00", "UAH"));

        CommandResult result = handler.handle(cmd(transfer, "ConfirmDebit", source.getId(), "100.00", "UAH"));

        assertEquals("DebitFailed", result.reply());
        assertEquals("RESERVATION_RELEASED", result.reason());
        assertBalance(source.getId(), "500.00", "0");
    }

    /** A credit command with another amount than the reservation credits the reserved amount: both sides stay equal. */
    @Test
    void credit_takesTheReservedAmount_notTheCommands() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));

        assertEquals("Credited", handler.handle(cmd(transfer, "CreditBeneficiary", destination.getId(), "999.00", "UAH")).reply());
        handler.handle(cmd(transfer, "ConfirmDebit", source.getId(), "100.00", "UAH"));

        assertBalance(destination.getId(), "100.00", "0");
        assertBalance(source.getId(), "400.00", "0");
    }

    @Test
    void release_afterConfirmedDebit_isAnsweredWithReleaseFailed_andDoesNotReturnMoney() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));
        handler.handle(cmd(transfer, "CreditBeneficiary", destination.getId(), "100.00", "UAH"));
        handler.handle(cmd(transfer, "ConfirmDebit", source.getId(), "100.00", "UAH"));

        CommandResult result = handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "100.00", "UAH"));

        assertEquals("ReleaseFailed", result.reply());
        assertEquals("DEBIT_ALREADY_CONFIRMED", result.reason());
        assertBalance(source.getId(), "400.00", "0");
    }

    // ---------- safeguards for manual resolution (commands of a new round) ----------

    @Test
    void credit_withoutActiveReservation_isRefused_soMoneyCannotAppearFromNowhere() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID released = UUID.randomUUID();
        handler.handle(cmd(released, "ReserveFunds", source.getId(), "100.00", "UAH"));
        handler.handle(cmd(released, "ReleaseFunds", source.getId(), "100.00", "UAH"));

        CommandResult afterRelease = handler.handle(cmd(released, "CreditBeneficiary", destination.getId(), "100.00", "UAH"));
        CommandResult noReservation = handler.handle(cmd(UUID.randomUUID(), "CreditBeneficiary", destination.getId(), "5.00", "UAH"));

        assertEquals("CreditFailed", afterRelease.reply());
        assertEquals("NO_ACTIVE_RESERVATION", afterRelease.reason());
        assertEquals("NO_ACTIVE_RESERVATION", noReservation.reason());
        assertBalance(destination.getId(), "0", "0");
    }

    @Test
    void credit_isIdempotentPerTransfer_evenWithNewCommandId() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));
        handler.handle(cmd(transfer, "CreditBeneficiary", destination.getId(), "100.00", "UAH"));

        // a new round after manual resolution: another commandId
        CommandResult again = handler.handle(new AccountCommand(UUID.randomUUID(), "CreditBeneficiary", transfer,
                destination.getId(), null, null, new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH),
                0, Instant.now(), null));

        assertEquals("Credited", again.reply());
        assertBalance(destination.getId(), "100.00", "0");
        assertEquals(1, ledger.findByTransferIdOrderById(transfer).size());
    }

    @Test
    void confirmDebit_beforeCredit_isRefused_soMoneyCannotDisappear() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));

        CommandResult result = handler.handle(cmd(transfer, "ConfirmDebit", source.getId(), "100.00", "UAH"));

        assertEquals("DebitFailed", result.reply());
        assertEquals("CREDIT_NOT_BOOKED", result.reason());
        assertBalance(source.getId(), "500.00", "100.00");
    }

    @Test
    void release_afterCredit_isRefused_soSenderIsNotRefundedTwice() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "100.00", "UAH"));
        handler.handle(cmd(transfer, "CreditBeneficiary", destination.getId(), "100.00", "UAH"));

        CommandResult result = handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "100.00", "UAH"));

        assertEquals("ReleaseFailed", result.reply());
        assertEquals("CREDIT_ALREADY_BOOKED", result.reason());
        assertBalance(source.getId(), "500.00", "100.00");
        assertBalance(destination.getId(), "100.00", "0");
    }

    // ---------- v3: atomic settlement; v2: reply as a choreography event ----------

    private static AccountCommand settle(UUID transfer, Account source, Account destination, String amount, UUID commandId) {
        return new AccountCommand(commandId, "SettleTransfer", transfer, source.getId(), source.getId(), destination.getId(),
                new AccountCommand.Amount(new BigDecimal(amount), CurrencyCode.UAH), 0, Instant.now(), null);
    }

    @Test
    void settle_creditsAndDebitsInOneTransaction_andIsIdempotentPerTransfer() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "120.00", "UAH"));

        CommandResult settled = handler.handle(settle(transfer, source, destination, "120.00", commandId(transfer, "SettleTransfer")));
        CommandResult again = handler.handle(settle(transfer, source, destination, "120.00", UUID.randomUUID()));

        assertEquals("Settled", settled.reply());
        assertEquals("Settled", again.reply(), "a retry with a new commandId (manual completion) doubles nothing");
        assertBalance(source.getId(), "380.00", "0");
        assertBalance(destination.getId(), "120.00", "0");
        assertEquals(List.of(LedgerEntry.Direction.CREDIT, LedgerEntry.Direction.DEBIT),
                ledger.findByTransferIdOrderById(transfer).stream().map(LedgerEntry::getDirection).toList());
    }

    @Test
    void settle_refusesWithoutReservation_orForInactiveBeneficiary_keepingTheReservationForCompensation() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        CommandResult noReserve = handler.handle(settle(UUID.randomUUID(), source, destination, "10.00", UUID.randomUUID()));
        assertEquals("SettleFailed", noReserve.reply());
        assertEquals("NO_ACTIVE_RESERVATION", noReserve.reason());

        UUID transfer = UUID.randomUUID();
        handler.handle(cmd(transfer, "ReserveFunds", source.getId(), "50.00", "UAH"));
        accountService.changeStatus(destination.getId(), AccountStatus.BLOCKED);
        CommandResult blocked = handler.handle(settle(transfer, source, destination, "50.00", UUID.randomUUID()));

        assertEquals("SettleFailed", blocked.reply());
        assertEquals("BENEFICIARY_NOT_ACTIVE", blocked.reason());
        assertBalance(source.getId(), "500.00", "50.00");          // the reservation stays: compensation releases it
        assertEquals("FundsReleased", handler.handle(cmd(transfer, "ReleaseFunds", source.getId(), "50.00", "UAH")).reply());
        assertBalance(source.getId(), "500.00", "0");
    }

    @Test
    void choreographyChannel_publishesTheResultAsAnEventWithFullTransferData() throws Exception {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        Account destination = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();

        CommandResult result = handler.handle(new AccountCommand(UUID.randomUUID(), "ReserveFunds", transfer, source.getId(),
                source.getId(), destination.getId(), new AccountCommand.Amount(new BigDecimal("30.00"), CurrencyCode.UAH),
                0, Instant.now(), source.getOwnerId()), AccountCommandHandler.Channel.CHOREOGRAPHY);

        assertEquals("FundsReserved", result.reply());
        assertTrue(replyTypesInOutbox().isEmpty(), "choreography has no reply to an orchestrator");
        String payload = jdbc.queryForObject(
                "SELECT payload FROM outbox_events WHERE topic = 'transfer.choreography'", String.class);
        assertEquals("FundsReserved", JsonPath.read(payload, "$.eventType"));
        assertEquals(destination.getId().toString(), JsonPath.read(payload, "$.destinationAccountId"));
        assertEquals(30.0, ((Number) JsonPath.read(payload, "$.amount.value")).doubleValue(), 1e-9);
    }

    @Test
    void processedMessages_olderThanRetention_arePurged() {
        UUID old = UUID.randomUUID();
        UUID fresh = UUID.randomUUID();
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '9 days')", old);
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '1 day')", fresh);

        assertEquals(1, cleanup.purge()); // default retention: 8 days
        assertEquals(List.of(fresh), jdbc.queryForList(
                "SELECT message_id FROM processed_messages WHERE consumer = 'test'", UUID.class));
    }

    @Test
    void balanceChange_evictsCachedAccount() {
        Account source = account(CurrencyCode.UAH, "500.00", null);
        accountService.get(source.getId()); // cache it
        Cache cache = cacheManager.getCache("accounts");
        assertNotNull(cache.get(source.getId()));

        handler.handle(cmd(UUID.randomUUID(), "ReserveFunds", source.getId(), "120.00", "UAH"));

        assertNull(cache.get(source.getId()), "stale balance must not stay in Redis");
        assertEquals(0, new BigDecimal("120.00").compareTo(accountService.get(source.getId()).getReserved()));
    }

    // ---------- helpers ----------

    private Account account(CurrencyCode currency, String balance, String dailyLimit) {
        String iban = "UA" + ThreadLocalRandom.current().ints(27, 0, 10)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append);
        Account account = accounts.save(Account.open(UUID.randomUUID(), iban, currency, "acc",
                dailyLimit == null ? null : new BigDecimal(dailyLimit)));
        // no deposit in this test: set the balance directly
        jdbc.update("UPDATE accounts SET balance = ? WHERE id = ?", new BigDecimal(balance), account.getId());
        return account;
    }

    private CommandResult reserve(Account account, String amount, String currency) {
        return handler.handle(cmd(UUID.randomUUID(), "ReserveFunds", account.getId(), amount, currency));
    }

    /** The initiator is the account's owner, as in every transfer (a reserve without one is refused). */
    private AccountCommand cmd(UUID transfer, String type, UUID accountId, String amount, String currency) {
        UUID initiator = accounts.findById(accountId).map(Account::getOwnerId).orElseGet(UUID::randomUUID); // a missing account: any initiator (refused as missing)
        return new AccountCommand(commandId(transfer, type), type, transfer, accountId, null, null,
                new AccountCommand.Amount(new BigDecimal(amount), CurrencyCode.valueOf(currency)), 0, Instant.now(),
                initiator);
    }

    private static UUID commandId(UUID transfer, String type) {
        return UUID.nameUUIDFromBytes((transfer + ":" + type).getBytes(StandardCharsets.UTF_8));
    }

    /** JSON in the CommandMessage format of transfer-service. */
    private static String command(UUID transfer, String type, UUID accountId, Account source, Account destination,
                                  String amount, String currency) {
        return """
                {"commandId":"%s","commandType":"%s","transferId":"%s","accountId":"%s",
                 "sourceAccountId":"%s","destinationAccountId":"%s",
                 "amount":{"value":%s,"currency":"%s"},"attempt":0,"issuedAt":"%s","initiatorId":"%s"}
                """.formatted(commandId(transfer, type), type, transfer, accountId, source.getId(),
                destination.getId(), amount, currency, Instant.now(), source.getOwnerId());
    }

    private void send(String json) throws Exception {
        String key = JsonPath.read(json, "$.accountId");
        kafkaTemplate.send(topics.accountCommands(), key, json).get();
    }

    private void assertRejected(CommandResult result, String reason) {
        assertEquals("ReserveFailed", result.reply());
        assertEquals(reason, result.reason());
    }

    private void assertBalance(UUID id, String balance, String reserved) {
        Account account = accounts.findById(id).orElseThrow();
        assertEquals(0, new BigDecimal(balance).compareTo(account.getBalance()), "balance");
        assertEquals(0, new BigDecimal(reserved).compareTo(account.getReserved()), "reserved");
    }

    private List<String> replyTypesInOutbox() {
        return outbox.findAll(org.springframework.data.domain.Sort.by("id")).stream()
                .filter(event -> event.getTopic().equals(topics.accountReplies()))
                .map(OutboxEvent::getEventType).toList();
    }

    private List<ConsumerRecord<String, String>> awaitReplies(UUID transfer, int count) {
        return awaitRecords(topics.accountReplies(), transfer, count);
    }

    /** Reads the topic from the beginning until count records of this transfer arrive (or 30 s pass). */
    /**
     * account.credits may still hold credits after SETTLE_MODE went from ASYNC_CREDIT back to ATOMIC (the default here):
     * they must still be applied, so its listener runs in every mode.
     */
    @Test
    void aCreditLeftInTheTopic_isAppliedInTheDefaultSettleMode() throws Exception {
        Account source = account(CurrencyCode.UAH, "0", null);
        Account beneficiary = account(CurrencyCode.UAH, "0", null);
        UUID transfer = UUID.randomUUID();
        String credit = """
                {"messageId":"%s","type":"CREDIT","transferId":"%s","accountId":"%s","counterpartyAccountId":"%s",
                 "amount":{"value":100.00,"currency":"UAH"},"occurredAt":"%s"}
                """.formatted(UUID.randomUUID(), transfer, beneficiary.getId(), source.getId(), Instant.now());
        kafkaTemplate.send(topics.accountCredits(), beneficiary.getId().toString(), credit).get();

        Instant deadline = Instant.now().plus(WAIT);
        while (Instant.now().isBefore(deadline)
                && accounts.findById(beneficiary.getId()).orElseThrow().getBalance().signum() == 0) {
            Thread.sleep(200);
        }
        assertBalance(beneficiary.getId(), "100.00", "0");
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM incoming_credits WHERE transfer_id = ?", Integer.class,
                transfer));
    }

    /** Consumer threads per listener: the global default (8), a per-listener override, the retry topics' own default. */
    @Test
    void listenerConcurrency_defaultsToTheGlobalValue_andIsSetPerListener() {
        Map<String, Integer> byTopic = new java.util.HashMap<>();
        Map<String, Boolean> running = new java.util.HashMap<>();
        listeners.getListenerContainers().forEach(container -> {
            String[] topics = container.getContainerProperties().getTopics();
            if (topics != null && topics.length == 1) {
                byTopic.put(topics[0], ((ConcurrentMessageListenerContainer<?, ?>) container).getConcurrency());
                running.put(topics[0], container.isRunning());
            }
        });
        assertEquals(8, byTopic.get("account.commands"));
        assertEquals(8, byTopic.get("transfer.choreography"));
        assertEquals(3, byTopic.get("account.credits"));
        assertEquals(2, byTopic.get("account.commands.shard-retry"));
        // the saga listeners run in every mode, account.credits included (it may hold credits after a mode change)
        assertTrue(running.get("account.commands"));
        assertTrue(running.get("account.credits"));
    }

    private List<ConsumerRecord<String, String>> awaitRecords(String topic, UUID transfer, int count) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + WAIT.toMillis();
            while (found.size() < count && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (transfer.toString().equals(JsonPath.read(record.value(), "$.transferId"))) {
                        found.add(record);
                    }
                }
            }
            // keep reading a little to notice extra (duplicated) records
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(1_000))) {
                if (transfer.toString().equals(JsonPath.read(record.value(), "$.transferId"))) {
                    found.add(record);
                }
            }
        }
        assertTrue(found.size() >= count, () -> "expected " + count + " records in " + topic + ", got " + found.size());
        found.sort(java.util.Comparator.comparing(record -> record.timestamp()));
        return found;
    }
}
