package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.TransactionBookedEvent;
import ua.edu.transfer.account.service.AccountService;
import ua.edu.transfer.account.service.Counterparties;
import ua.edu.transfer.account.service.LedgerBooking;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static ua.edu.transfer.account.TestJwt.CLIENT1;

/**
 * app.saga.batch.counterparty-prefetch and app.cache.batched-evictions on: a batch reads its counterparties with one
 * query up front, and evicts its accounts from the cache with one Redis DEL after the commit. The results are those of
 * the old path ({@link BatchedLookupsOldPathIntegrationTest} runs the same tests with both off): the same counterparty
 * in every history event, evictions only after the commit and none on a rollback.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT", "app.saga.batch.max-distinct-accounts=0",
        "app.saga.batch.counterparty-prefetch=true", "app.cache.batched-evictions=true"})
@Testcontainers
class BatchedLookupsIntegrationTest {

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

    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper mapper;
    @Autowired AccountCommandListener listener;
    @Autowired AccountService accountService;
    @SpyBean AccountRepository accounts;
    @Autowired Counterparties counterparties;
    @Autowired LedgerBooking booking;
    @Autowired CacheManager cacheManager;
    @Autowired RedisConnectionFactory redisConnections;
    @Autowired PlatformTransactionManager transactionManager;

    Account source;
    Account beneficiary;
    Account beneficiary2;
    long offset;

    /** true: the batched path under test; the subclass runs the old one. */
    boolean batched() {
        return true;
    }

    @BeforeEach
    void setUp() {
        jdbc.execute("TRUNCATE deposits, processed_messages, outbox_events, ledger_entries, fund_reservations, accounts, "
                + "account_directory CASCADE");
        cacheManager.getCache("accounts").clear();
        source = account("1000.00");
        beneficiary = account("0");
        beneficiary2 = account("0");
        clearInvocations(accounts);
    }

    @Test
    void aBatch_namesEveryCounterparty_asTheOldLookupDoes() throws Exception {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        listener.onCommands(List.of(
                record(command("ReserveFunds", t1, source.getId(), beneficiary.getId())),
                record(command("SettleTransfer", t1, source.getId(), beneficiary.getId())),
                record(command("ReserveFunds", t2, source.getId(), beneficiary2.getId())),
                record(command("CreditBeneficiary", t2, beneficiary2.getId(), beneficiary2.getId())),
                record(command("ConfirmDebit", t2, source.getId(), beneficiary2.getId()))));

        // (account, direction, counterparty IBAN) of each history event, in booking order
        List<String> booked = new ArrayList<>();
        for (String payload : jdbc.queryForList("SELECT payload FROM outbox_events WHERE event_type = 'TransactionBooked' "
                + "ORDER BY id", String.class)) {
            JsonNode event = mapper.readTree(payload);
            booked.add(event.get("accountId").asText() + " " + event.get("direction").asText() + " "
                    + event.at("/counterparty/iban").asText() + " " + event.at("/counterparty/name").asText());
        }
        assertThat(booked).containsExactlyInAnyOrder(
                source.getId() + " DEBIT " + beneficiary.getIban() + " Main",
                beneficiary.getId() + " CREDIT " + source.getIban() + " Main",
                beneficiary2.getId() + " CREDIT " + source.getIban() + " Main",
                source.getId() + " DEBIT " + beneficiary2.getIban() + " Main");
        if (batched()) {
            verify(accounts, never()).findById(any()); // every counterparty came from the batch's one query
        } else {
            verify(accounts, atLeastOnce()).findById(any());
        }
    }

    /**
     * Own account, an account known only from the directory (another shard), one unknown at the prefetch whose directory
     * row is committed during the transaction (seen, as by the old lookup), and one unknown altogether.
     */
    @Test
    void ownDirectoryLateAndUnknownCounterparties() {
        UUID elsewhere = directoryRow("UA00ELSEWHERE", "Other shard");
        UUID late = UUID.randomUUID();
        UUID unknown = UUID.randomUUID();
        AtomicReference<List<TransactionBookedEvent.Counterparty>> found = new AtomicReference<>();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            counterparties.prefetch(List.of(source.getId(), elsewhere, late, unknown));
            TransactionTemplate other = new TransactionTemplate(transactionManager);
            other.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            other.executeWithoutResult(inner -> directoryRow(late, "UA00LATE", "Late"));
            List<TransactionBookedEvent.Counterparty> result = new ArrayList<>();
            result.add(counterparties.of(source.getId()));
            result.add(counterparties.of(elsewhere));
            result.add(counterparties.of(late));
            result.add(counterparties.of(unknown));
            found.set(result);
        });
        assertThat(found.get()).containsExactly(
                new TransactionBookedEvent.Counterparty("Main", source.getIban(), null),
                new TransactionBookedEvent.Counterparty("Other shard", "UA00ELSEWHERE", null),
                new TransactionBookedEvent.Counterparty("Late", "UA00LATE", null),
                null);
    }

    @Test
    void cachedAccounts_areEvictedAfterTheBatch_withOneDelWhenBatched() throws Exception {
        List<UUID> all = List.of(source.getId(), beneficiary.getId(), beneficiary2.getId());
        all.forEach(accountService::get); // cache them
        Cache cache = cacheManager.getCache("accounts");
        all.forEach(id -> assertThat(cache.get(id)).as("cached").isNotNull());
        resetRedisStats();

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        listener.onCommands(List.of(
                record(command("ReserveFunds", t1, source.getId(), beneficiary.getId())),
                record(command("SettleTransfer", t1, source.getId(), beneficiary.getId())),
                record(command("ReserveFunds", t2, source.getId(), beneficiary2.getId())),
                record(command("CreditBeneficiary", t2, beneficiary2.getId(), beneficiary2.getId()))));

        all.forEach(id -> assertThat(cache.get(id)).as("evicted: " + id).isNull());
        if (batched()) {
            assertThat(delCalls()).as("one DEL for the batch").isEqualTo(1);
        } else {
            assertThat(delCalls()).as("one DEL per eviction").isGreaterThan(1);
        }
    }

    @Test
    void anEviction_waitsForTheCommit_andARollbackKeepsTheEntry() {
        Cache cache = cacheManager.getCache("accounts");
        accountService.get(source.getId());
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(status -> {
            booking.evict(source.getId());
            assertThat(cache.get(source.getId())).as("still cached before the commit").isNotNull();
        });
        assertThat(cache.get(source.getId())).as("evicted after the commit").isNull();

        accountService.get(source.getId());
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            booking.evict(source.getId());
            throw new IllegalStateException("rolled back");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(cache.get(source.getId())).as("a rollback evicts nothing").isNotNull();
    }

    private Account account(String balance) {
        String iban = "UA" + ThreadLocalRandom.current().ints(27, 0, 10)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append);
        Account account = accounts.save(Account.open(CLIENT1, iban, CurrencyCode.UAH, "Main", null));
        jdbc.update("UPDATE accounts SET balance = ? WHERE id = ?", new BigDecimal(balance), account.getId());
        return account;
    }

    private UUID directoryRow(String iban, String name) {
        UUID id = UUID.randomUUID();
        directoryRow(id, iban, name);
        return id;
    }

    private void directoryRow(UUID id, String iban, String name) {
        jdbc.update("INSERT INTO account_directory (id, owner_id, iban, name, currency, status, updated_at) "
                + "VALUES (?, ?, ?, ?, 'UAH', 'ACTIVE', ?)", id, CLIENT1, iban, name, Timestamp.from(Instant.now()));
    }

    private void resetRedisStats() {
        try (RedisConnection connection = redisConnections.getConnection()) {
            connection.serverCommands().resetConfigStats();
        }
    }

    private long delCalls() {
        try (RedisConnection connection = redisConnections.getConnection()) {
            Properties stats = connection.serverCommands().info("commandstats");
            String del = stats == null ? null : stats.getProperty("cmdstat_del");
            if (del == null) {
                return 0;
            }
            // "calls=1,usec=12,..."
            return Long.parseLong(del.split(",")[0].substring("calls=".length()));
        }
    }

    private AccountCommand command(String type, UUID transfer, UUID account, UUID destination) {
        return new AccountCommand(UUID.randomUUID(), type, transfer, account, source.getId(), destination,
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private ConsumerRecord<String, String> record(AccountCommand command) throws Exception {
        return new ConsumerRecord<>("account.commands", 0, offset++, command.accountId().toString(),
                mapper.writeValueAsString(command));
    }
}
