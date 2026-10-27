package ua.edu.transfer.account;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.CommandResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.CLIENT2;
import static ua.edu.transfer.account.TestJwt.operator;

/**
 * Steps of one transfer on different accounts running concurrently (different Kafka keys, different consumer threads).
 * The interleaving is deterministic: one transaction is held open while the other runs between its steps.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT"})
@Testcontainers
class AccountConcurrencyIntegrationTest {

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
    @Autowired AccountCommandHandler handler;
    @Autowired PlatformTransactionManager transactionManager;
    MockMvc mvc;

    UUID source;
    UUID beneficiary;

    @BeforeEach
    void setUp() throws Exception {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
        jdbc.execute("TRUNCATE deposits, processed_messages, outbox_events, ledger_entries, fund_reservations, accounts CASCADE");
        source = account(CLIENT1);
        beneficiary = account(CLIENT2);
        mvc.perform(post("/api/v1/accounts/{id}/deposits", source).with(operator()).header("Idempotency-Key", "d1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":1000.00,\"currency\":\"UAH\"}"))
                .andExpect(status().isCreated());
    }

    /**
     * CreditBeneficiary (locks the beneficiary) and ReleaseFunds (locks the sender) of one transfer. Each checks the other's
     * state (active reservation / not credited yet) with a plain read: without a common lock both see the state before the
     * other commits, the beneficiary gets the money and the sender gets the reservation back (money from nowhere).
     */
    @Test
    void creditAndReleaseOfTheSameTransfer_neverBothSucceed() throws Exception {
        UUID transfer = UUID.randomUUID();
        assertThat(handler.handle(command("ReserveFunds", transfer, source)).reply()).isEqualTo("FundsReserved");

        CountDownLatch creditDone = new CountDownLatch(1);
        CountDownLatch releaseDone = new CountDownLatch(1);
        CompletableFuture<CommandResult> credit = CompletableFuture.supplyAsync(() ->
                new TransactionTemplate(transactionManager).execute(status -> {
                    CommandResult result = handler.handle(command("CreditBeneficiary", transfer, beneficiary));
                    creditDone.countDown();
                    await(releaseDone, 2);            // the credit transaction has not committed yet
                    return result;
                }));
        await(creditDone, 10);
        CompletableFuture<CommandResult> release = CompletableFuture.supplyAsync(() -> {
            CommandResult result = handler.handle(command("ReleaseFunds", transfer, source));
            releaseDone.countDown();
            return result;
        });
        CommandResult creditResult = credit.get(20, TimeUnit.SECONDS);
        CommandResult releaseResult = release.get(20, TimeUnit.SECONDS);

        boolean credited = jdbc.queryForObject(
                "SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'", Integer.class, transfer) > 0;
        String reservation = jdbc.queryForObject("SELECT status FROM fund_reservations WHERE transfer_id = ?", String.class, transfer);
        assertThat(credited && "RELEASED".equals(reservation))
                .as("credit %s + release %s: credited=%s, reservation=%s", creditResult, releaseResult, credited, reservation)
                .isFalse();
        if (credited) {
            // the credit won: the reservation is intact and the saga finishes with an ordinary debit
            assertThat(handler.handle(command("ConfirmDebit", transfer, source)).reply()).isEqualTo("Debited");
        }
        assertMoneyBalanced();
    }

    /**
     * SettleTransfer (v3) used to read the reservation before locking the accounts. Meanwhile ReleaseFunds of the same
     * transfer holds the sender's account and releases the reservation; after its commit the settlement worked with the
     * stale RESERVED copy: credited the beneficiary and debited a sender reservation that belongs to another transfer.
     */
    @Test
    void settleAfterAConcurrentRelease_doesNotUseTheStaleReservation() throws Exception {
        UUID released = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        handler.handle(command("ReserveFunds", released, source));
        handler.handle(command("ReserveFunds", other, source));          // a reservation of another transfer on the same account

        CountDownLatch releaseHoldsTheAccount = new CountDownLatch(1);
        CompletableFuture<CommandResult> release = CompletableFuture.supplyAsync(() ->
                new TransactionTemplate(transactionManager).execute(status -> {
                    CommandResult result = handler.handle(command("ReleaseFunds", released, source));
                    releaseHoldsTheAccount.countDown();
                    sleep(700);                                          // meanwhile the settlement reads the reservation and waits for the lock
                    return result;
                }));
        await(releaseHoldsTheAccount, 10);
        CompletableFuture<CommandResult> settle = CompletableFuture.supplyAsync(() ->
                handler.handle(command("SettleTransfer", released, source)));
        release.get(20, TimeUnit.SECONDS);
        CommandResult settleResult = settle.get(20, TimeUnit.SECONDS);

        assertThat(jdbc.queryForObject("SELECT status FROM fund_reservations WHERE transfer_id = ?", String.class, released))
                .as("settle -> %s", settleResult).isEqualTo("RELEASED");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE transfer_id = ?", Integer.class, released))
                .isZero();
        assertMoneyBalanced();
    }

    /**
     * No money appears or disappears (balances plus credits not yet folded in DEFERRED mode equal deposits); an account's
     * reserved amount equals the sum of its active reservations.
     */
    void assertMoneyBalanced() {
        BigDecimal balances = jdbc.queryForObject("SELECT (SELECT coalesce(sum(balance), 0) FROM accounts)"
                + " + (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE applied_at IS NULL)", BigDecimal.class);
        BigDecimal deposits = jdbc.queryForObject("SELECT coalesce(sum(amount), 0) FROM deposits", BigDecimal.class);
        assertThat(balances).isEqualByComparingTo(deposits);
        BigDecimal reserved = jdbc.queryForObject("SELECT reserved FROM accounts WHERE id = ?", BigDecimal.class, source);
        BigDecimal active = jdbc.queryForObject(
                "SELECT coalesce(sum(amount), 0) FROM fund_reservations WHERE account_id = ? AND status = 'RESERVED'",
                BigDecimal.class, source);
        assertThat(reserved).as("reserved == sum of active reservations").isEqualByComparingTo(active);
    }

    private AccountCommand command(String type, UUID transfer, UUID account) {
        return new AccountCommand(UUID.randomUUID(), type, transfer, account, source, beneficiary,
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private UUID account(UUID owner) throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"Main\"}".formatted(owner)))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return UUID.fromString(JsonPath.read(body, "$.id"));
    }

    private static void await(CountDownLatch latch, int seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
