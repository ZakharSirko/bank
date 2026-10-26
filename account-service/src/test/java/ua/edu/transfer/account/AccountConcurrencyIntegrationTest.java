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
 * Кроки одного переказу над різними рахунками, виконані одночасно (різні ключі Kafka - різні потоки споживачів).
 * Перебіг відтворено детерміновано: одна транзакція тримається відкритою, поки друга виконується між її кроками.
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
     * CreditBeneficiary (блокує рахунок отримувача) і ReleaseFunds (блокує рахунок відправника) одного переказу.
     * Кожен перевіряє стан іншого (активний резерв / ще не зараховано) звичайним читанням: без спільного замка обидва
     * бачать стан до коміту іншого, і отримувач отримує гроші, а відправник - назад свій резерв (гроші з нічого).
     */
    @Test
    void creditAndReleaseOfTheSameTransfer_neverBothSucceed() throws Exception {
        UUID transfer = UUID.randomUUID();
        assertThat(handler.handle(command("ReserveFunds", transfer, source)).reply()).isEqualTo("FundsReserved");

        CountDownLatch creditDone = new CountDownLatch(1);
        CountDownLatch releaseDone = new CountDownLatch(1);
        CompletableFuture<CommandResult> credit = CompletableFuture.supplyAsync(() ->
                new TransactionTemplate(transactionManager).execute(status -> {
                    CommandResult r = handler.handle(command("CreditBeneficiary", transfer, beneficiary));
                    creditDone.countDown();
                    await(releaseDone, 2);            // транзакція зарахування ще не зафіксована
                    return r;
                }));
        await(creditDone, 10);
        CompletableFuture<CommandResult> release = CompletableFuture.supplyAsync(() -> {
            CommandResult r = handler.handle(command("ReleaseFunds", transfer, source));
            releaseDone.countDown();
            return r;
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
            // зарахування виграло: резерв цілий, і сага завершується звичайним списанням
            assertThat(handler.handle(command("ConfirmDebit", transfer, source)).reply()).isEqualTo("Debited");
        }
        assertMoneyBalanced();
    }

    /**
     * SettleTransfer (v3) читав резерв до того, як заблокувати рахунки. ReleaseFunds того самого переказу тим часом
     * тримає рахунок відправника і знімає резерв; після його коміту розрахунок працював зі старою копією резерву
     * (RESERVED): зараховував отримувачу і списував з резерву відправника, що належить іншому переказу.
     */
    @Test
    void settleAfterAConcurrentRelease_doesNotUseTheStaleReservation() throws Exception {
        UUID released = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        handler.handle(command("ReserveFunds", released, source));
        handler.handle(command("ReserveFunds", other, source));          // резерв іншого переказу на тому самому рахунку

        CountDownLatch releaseHoldsTheAccount = new CountDownLatch(1);
        CompletableFuture<CommandResult> release = CompletableFuture.supplyAsync(() ->
                new TransactionTemplate(transactionManager).execute(status -> {
                    CommandResult r = handler.handle(command("ReleaseFunds", released, source));
                    releaseHoldsTheAccount.countDown();
                    sleep(700);                                          // розрахунок тим часом читає резерв і чекає замка
                    return r;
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
     * Гроші не з'являються і не зникають (баланси плюс ще не згорнуті зарахування режиму DEFERRED дорівнюють депозитам);
     * резерв рахунку дорівнює сумі його активних резервів.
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
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
