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
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.CreditFolder;
import ua.edu.transfer.account.service.AccountService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.CLIENT2;
import static ua.edu.transfer.account.TestJwt.operator;

/**
 * Deferred credits (app.credits.mode=DEFERRED) on real PostgreSQL: a credit is a booking without locking the beneficiary,
 * CreditFolder folds it into the balance. Same guarantees: no money appears or disappears (balances + unapplied credits
 * = deposits), unapplied money cannot be spent, each booking is applied exactly once, a closed account gets no credits.
 * The fold scheduler is off here; folding is called explicitly.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DEFERRED", "app.credits.fold-interval-ms=3600000"})
@Testcontainers
class DeferredCreditsIntegrationTest {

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
    @Autowired CreditFolder folder;
    @Autowired AccountService accounts;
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
        deposit(source, "1000.00");
    }

    @Test
    void pendingCredit_isVisibleButNotSpendable_untilFolded() throws Exception {
        UUID transferId = UUID.randomUUID();
        assertThat(handle("ReserveFunds", transferId, source, source, beneficiary, "100.00", CLIENT1)).isEqualTo("FundsReserved");
        assertThat(handle("CreditBeneficiary", transferId, beneficiary, source, beneficiary, "100.00", CLIENT1)).isEqualTo("Credited");

        // the booking exists at once (history, idempotency, step checks), the beneficiary's balance does not change yet
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'"
                + " AND applied_at IS NULL AND balance_after IS NULL", Integer.class, transferId)).isOne();
        assertThat(balance(beneficiary)).isEqualByComparingTo("0");
        mvc.perform(get("/api/v1/accounts/{id}", beneficiary).with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.balance").value(0.0))
                .andExpect(jsonPath("$.pendingCredits").value(100.0))
                .andExpect(jsonPath("$.availableBalance").value(0.0));
        // unapplied money cannot be spent
        assertThat(handle("ReserveFunds", UUID.randomUUID(), beneficiary, beneficiary, source, "50.00", CLIENT2))
                .isEqualTo("ReserveFailed");

        assertThat(handle("ConfirmDebit", transferId, source, source, beneficiary, "100.00", CLIENT1)).isEqualTo("Debited");
        assertMoneyBalanced();

        assertThat(folder.foldAll()).isEqualTo(1);
        assertThat(balance(beneficiary)).isEqualByComparingTo("100.00");
        assertThat(jdbc.queryForObject("SELECT balance_after FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'",
                BigDecimal.class, transferId)).isEqualByComparingTo("100.00");
        mvc.perform(get("/api/v1/accounts/{id}", beneficiary).with(operator()))
                .andExpect(jsonPath("$.balance").value(100.0))
                .andExpect(jsonPath("$.pendingCredits").value(0.0))
                .andExpect(jsonPath("$.availableBalance").value(100.0));
        assertThat(handle("ReserveFunds", UUID.randomUUID(), beneficiary, beneficiary, source, "50.00", CLIENT2))
                .isEqualTo("FundsReserved");
        assertThat(folder.foldAll()).as("a folded booking is not applied twice").isZero();
        assertMoneyBalanced();
    }

    /**
     * A v3 settlement does not lock the beneficiary: another transaction holding its row does not delay the settlement.
     */
    @Test
    void settle_doesNotWaitForTheBeneficiaryRow() throws Exception {
        UUID transferId = UUID.randomUUID();
        handle("ReserveFunds", transferId, source, source, beneficiary, "100.00", CLIENT1);
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        CompletableFuture<Void> lockHolder = CompletableFuture.runAsync(() -> new TransactionTemplate(transactionManager)
                .executeWithoutResult(status -> {
                    // this is how a saga step or a batch where it is the sender holds the account (AccountRepository.lockById)
                    jdbc.queryForList("SELECT id FROM accounts WHERE id = ? FOR NO KEY UPDATE", beneficiary);
                    holding.countDown();
                    await(done, 10);
                }));
        await(holding, 10);

        long started = System.nanoTime();
        String reply = handle("SettleTransfer", transferId, source, source, beneficiary, "100.00", CLIENT1);
        long ms = (System.nanoTime() - started) / 1_000_000;
        done.countDown();
        lockHolder.get(10, TimeUnit.SECONDS);

        assertThat(reply).isEqualTo("Settled");
        assertThat(ms).as("the settlement did not wait for the beneficiary's account lock").isLessThan(1000);
        folder.foldAll();
        assertThat(balance(beneficiary)).isEqualByComparingTo("100.00");
        assertThat(balance(source)).isEqualByComparingTo("900.00");
        assertMoneyBalanced();
    }

    @Test
    void concurrentCredits_withConcurrentFolders_applyEachEntryExactlyOnce() throws Exception {
        int transfers = 40;
        List<UUID> ids = new ArrayList<>();
        for (int index = 0; index < transfers; index++) {
            UUID transferId = UUID.randomUUID();
            ids.add(transferId);
            handle("ReserveFunds", transferId, source, source, beneficiary, "10.00", CLIENT1);
        }
        AtomicBoolean crediting = new AtomicBoolean(true);
        List<CompletableFuture<Void>> folders = List.of(
                CompletableFuture.runAsync(() -> { while (crediting.get()) { folder.foldAll(); } }),
                CompletableFuture.runAsync(() -> { while (crediting.get()) { folder.foldAll(); } }));
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<CompletableFuture<String>> credits = ids.stream().map(transferId -> CompletableFuture.supplyAsync(
                () -> handle("CreditBeneficiary", transferId, beneficiary, source, beneficiary, "10.00", CLIENT1), pool)).toList();
        for (CompletableFuture<String> credit : credits) {
            assertThat(credit.get(30, TimeUnit.SECONDS)).isEqualTo("Credited");
        }
        crediting.set(false);
        for (CompletableFuture<Void> folder : folders) {
            folder.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();
        folder.foldAll();

        assertThat(balance(beneficiary)).isEqualByComparingTo("400.00");
        assertThat(jdbc.queryForObject("SELECT sum(amount) FROM ledger_entries WHERE account_id = ? AND direction = 'CREDIT'",
                BigDecimal.class, beneficiary)).as("balance = sum of the credits").isEqualByComparingTo("400.00");
        // in the order the folders applied them (a booking committed later than a higher id is folded in a later pass;
        // within one pass in id order), each booking adds its 10.00 once: 10, 20, ..., 400
        List<BigDecimal> balanceAfter = jdbc.queryForList("SELECT balance_after FROM ledger_entries WHERE account_id = ?"
                + " AND direction = 'CREDIT' ORDER BY applied_at, id", BigDecimal.class, beneficiary);
        assertThat(balanceAfter).hasSize(transfers);
        for (int index = 0; index < transfers; index++) {
            assertThat(balanceAfter.get(index)).as("booking %d applied exactly once, in the order of application", index)
                    .isEqualByComparingTo(BigDecimal.TEN.multiply(BigDecimal.valueOf(index + 1)));
        }
        for (UUID transferId : ids) {
            handle("ConfirmDebit", transferId, source, source, beneficiary, "10.00", CLIENT1);
        }
        assertMoneyBalanced();
    }

    /** A crash in the middle of folding rolls back and applies nothing; the next fold applies exactly once. */
    @Test
    void rolledBackFold_appliesNothing_andTheNextFoldAppliesOnce() throws Exception {
        UUID transferId = UUID.randomUUID();
        handle("ReserveFunds", transferId, source, source, beneficiary, "100.00", CLIENT1);
        handle("SettleTransfer", transferId, source, source, beneficiary, "100.00", CLIENT1);

        Throwable crash = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            assertThat(folder.foldAll()).isEqualTo(1);
            throw new IllegalStateException("crash before commit");
        }));
        assertThat(crash).hasMessage("crash before commit");
        assertThat(balance(beneficiary)).isEqualByComparingTo("0");
        assertThat(pending(beneficiary)).isEqualByComparingTo("100.00");
        assertMoneyBalanced();

        assertThat(folder.foldAll()).isEqualTo(1);
        assertThat(balance(beneficiary)).isEqualByComparingTo("100.00");
        assertThat(pending(beneficiary)).isEqualByComparingTo("0");
        assertMoneyBalanced();
    }

    /**
     * A credit checks the beneficiary's status without the row lock. A close that arrives before the credit commits waits for
     * it (advisory lock), sees the unapplied credit and is refused; without that a closed account would receive money.
     */
    @Test
    void closingAnAccount_waitsForAnInFlightCredit_andRefusesWhilePending() throws Exception {
        UUID transferId = UUID.randomUUID();
        handle("ReserveFunds", transferId, source, source, beneficiary, "100.00", CLIENT1);
        CountDownLatch credited = new CountDownLatch(1);
        CompletableFuture<String> credit = CompletableFuture.supplyAsync(() -> new TransactionTemplate(transactionManager)
                .execute(status -> {
                    String result = handle("CreditBeneficiary", transferId, beneficiary, source, beneficiary, "100.00", CLIENT1);
                    credited.countDown();
                    sleep(700);                                      // the credit has not committed yet
                    return result;
                }));
        await(credited, 10);

        long started = System.nanoTime();
        Throwable refused = catchThrowable(() -> accounts.close(beneficiary));
        long ms = (System.nanoTime() - started) / 1_000_000;

        assertThat(credit.get(10, TimeUnit.SECONDS)).isEqualTo("Credited");
        assertThat(refused).isInstanceOf(ConflictException.class).hasMessageContaining("not yet applied");
        assertThat(ms).as("the close waited for the credit in flight").isGreaterThanOrEqualTo(400);
        assertThat(jdbc.queryForObject("SELECT status FROM accounts WHERE id = ?", String.class, beneficiary)).isEqualTo("ACTIVE");
    }

    /**
     * Property: random v3 transfers (reserve, then settle or release) between a few accounts, concurrently with folding.
     * Every snapshot along the way: balances + unapplied = deposits, no negative balance, reserved never above the balance.
     * At the end everything is folded and each transfer is either settled (CREDIT and DEBIT) or released (no CREDIT).
     */
    @Test
    void randomConcurrentTransfers_withFolding_keepTheMoneyInvariantAtEverySnapshot() throws Exception {
        List<UUID> all = new ArrayList<>(List.of(source, beneficiary));
        for (int round = 0; round < 4; round++) {
            all.add(account(CLIENT1));
        }
        for (UUID account : all.subList(1, all.size())) {
            deposit(account, "1000.00");
        }
        Random random = new Random(7);
        Map<UUID, Boolean> settled = new ConcurrentHashMap<>();
        List<String> violations = new CopyOnWriteArrayList<>();
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Void> folding = CompletableFuture.runAsync(() -> { while (running.get()) { folder.foldAll(); } });
        CompletableFuture<Void> checking = CompletableFuture.runAsync(() -> {
            while (running.get()) {
                String violation = snapshotViolation();
                if (violation != null) {
                    violations.add(violation);
                }
            }
        });
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<CompletableFuture<Void>> work = new ArrayList<>();
        for (int index = 0; index < 120; index++) {
            UUID from = all.get(random.nextInt(all.size()));
            UUID to = all.get(random.nextInt(all.size()));
            if (from.equals(to)) {
                continue;
            }
            String amount = (1 + random.nextInt(100)) + ".00";
            boolean settle = random.nextDouble() < 0.7;
            UUID transferId = UUID.randomUUID();
            UUID owner = from.equals(beneficiary) ? CLIENT2 : CLIENT1;
            work.add(CompletableFuture.runAsync(() -> {
                handle("ReserveFunds", transferId, from, from, to, amount, owner);
                if (settle) {
                    settled.put(transferId, "Settled".equals(handle("SettleTransfer", transferId, from, from, to, amount, owner)));
                } else {
                    handle("ReleaseFunds", transferId, from, from, to, amount, owner);
                    settled.put(transferId, false);
                }
            }, pool));
        }
        for (CompletableFuture<Void> task : work) {
            task.get(60, TimeUnit.SECONDS);
        }
        running.set(false);
        folding.get(30, TimeUnit.SECONDS);
        checking.get(30, TimeUnit.SECONDS);
        pool.shutdown();
        folder.foldAll();

        assertThat(violations).isEmpty();
        assertThat(snapshotViolation()).isNull();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE applied_at IS NULL", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT coalesce(sum(reserved), 0) FROM accounts", BigDecimal.class)).isEqualByComparingTo("0");
        settled.forEach((transferId, ok) -> {
            int credits = jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'CREDIT'",
                    Integer.class, transferId);
            int debits = jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE transfer_id = ? AND direction = 'DEBIT'",
                    Integer.class, transferId);
            assertThat(credits).as("transfer %s settled=%s", transferId, ok).isEqualTo(ok ? 1 : 0);
            assertThat(debits).as("transfer %s settled=%s", transferId, ok).isEqualTo(ok ? 1 : 0);
        });
    }

    /** One query, one snapshot: a money-invariant violation, or null. */
    private String snapshotViolation() {
        Map<String, Object> snapshot = jdbc.queryForMap("""
                SELECT (SELECT coalesce(sum(balance), 0) FROM accounts)
                       + (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE applied_at IS NULL)
                       - (SELECT coalesce(sum(amount), 0) FROM deposits) AS diff,
                       (SELECT count(*) FROM accounts WHERE balance < 0 OR reserved < 0 OR reserved > balance) AS bad
                """);
        boolean ok = ((BigDecimal) snapshot.get("diff")).signum() == 0 && ((Number) snapshot.get("bad")).longValue() == 0;
        return ok ? null : snapshot.toString();
    }

    private void assertMoneyBalanced() {
        assertThat(snapshotViolation()).isNull();
    }

    private String handle(String type, UUID transfer, UUID account, UUID from, UUID to, String amount, UUID initiator) {
        return handler.handle(new AccountCommand(UUID.randomUUID(), type, transfer, account, from, to,
                new AccountCommand.Amount(new BigDecimal(amount), CurrencyCode.UAH), 0, Instant.now(), initiator)).reply();
    }

    private BigDecimal balance(UUID id) {
        return jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, id);
    }

    private BigDecimal pending(UUID id) {
        return jdbc.queryForObject("SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE account_id = ? AND applied_at IS NULL",
                BigDecimal.class, id);
    }

    private UUID account(UUID owner) throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"Main\"}".formatted(owner)))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return UUID.fromString(JsonPath.read(body, "$.id"));
    }

    private void deposit(UUID account, String amount) throws Exception {
        mvc.perform(post("/api/v1/accounts/{id}/deposits", account).with(operator()).header("Idempotency-Key", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":%s,\"currency\":\"UAH\"}".formatted(amount)))
                .andExpect(status().isCreated());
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
