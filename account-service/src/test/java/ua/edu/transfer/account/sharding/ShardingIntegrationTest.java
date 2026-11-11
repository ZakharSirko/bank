package ua.edu.transfer.account.sharding;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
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
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.messaging.AccountCommandListener;
import ua.edu.transfer.account.messaging.AccountDirectoryListener;
import ua.edu.transfer.account.messaging.ChoreographyListener;
import ua.edu.transfer.account.messaging.CreditTransitListener;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.ChoreographyEvent;
import ua.edu.transfer.account.saga.CreditFolder;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.AccountService;
import ua.edu.transfer.account.service.DepositService;
import ua.edu.transfer.account.service.MoneyInvariant;
import ua.edu.transfer.account.service.TransferStateService;
import ua.edu.transfer.common.sharding.AccountShards;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.CLIENT2;
import static ua.edu.transfer.account.TestJwt.OPERATOR;
import static ua.edu.transfer.account.TestJwt.operator;

/**
 * account-db in two shards (two PostgreSQL containers). Kafka is not running: messages that would travel through it
 * (account.events for the directory, account.credits between shards) are taken from the shards' outbox tables and handed
 * to the listeners, the way the outbox publisher and the consumer would.
 * <p>
 * Accounts: a0 and c0 in shard 0, b1 in shard 1; a0 is the sender.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.sharding.directory-listener.enabled=false",
        "app.credits.mode=DEFERRED", "app.credits.fold-interval-ms=3600000", "app.sharding.enabled=true"})
@Testcontainers
class ShardingIntegrationTest {

    static final String TABLES = "deposits, processed_messages, outbox_events, ledger_entries, fund_reservations, "
            + "outgoing_credits, incoming_credits, account_directory, iban_registry, accounts";

    @Container
    static PostgreSQLContainer<?> shard0 = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static PostgreSQLContainer<?> shard1 = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("app.sharding.urls", () -> shard0.getJdbcUrl() + "," + shard1.getJdbcUrl());
        registry.add("spring.datasource.url", shard0::getJdbcUrl);
        registry.add("spring.datasource.username", shard0::getUsername);
        registry.add("spring.datasource.password", shard0::getPassword);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    @Autowired ObjectMapper mapper;
    @Autowired Shards shards;
    @Autowired AccountOpening opening;
    @Autowired AccountService accountService;
    @Autowired DepositService deposits;
    @Autowired AccountCommandListener commands;
    @Autowired ChoreographyListener choreography;
    @Autowired CreditTransitListener credits;
    @Autowired AccountDirectoryListener directory;
    @Autowired CreditFolder folder;
    @Autowired MoneyInvariant invariant;
    @Autowired TransferStateService transferState;

    final List<JdbcTemplate> db = new ArrayList<>();
    final Set<String> delivered = new HashSet<>();
    long offset;
    MockMvc mvc;
    UUID a0;
    UUID c0;
    UUID b1;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
        db.clear();
        for (PostgreSQLContainer<?> shard : List.of(shard0, shard1)) {
            JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(shard.getJdbcUrl(), shard.getUsername(),
                    shard.getPassword()));
            jdbc.execute("TRUNCATE " + TABLES + " CASCADE");
            db.add(jdbc);
        }
        delivered.clear();
        a0 = accountIn(0, CLIENT1);
        c0 = accountIn(0, CLIENT2);
        b1 = accountIn(1, CLIENT2);
        deposits.deposit(a0, OPERATOR, "seed-" + a0, new DepositRequest(new BigDecimal("1000.00"), CurrencyCode.UAH, null));
        syncDirectory();
    }

    @Test
    void accountsLiveInTheirShard_ibansAreRegisteredGlobally_andListsMergeTheShards() throws Exception {
        assertThat(shards.of(a0)).isZero();
        assertThat(shards.of(b1)).isOne();
        assertThat(count(0, "SELECT count(*) FROM accounts WHERE id = '" + a0 + "'")).isOne();
        assertThat(count(1, "SELECT count(*) FROM accounts WHERE id = '" + a0 + "'")).isZero();
        assertThat(count(1, "SELECT count(*) FROM accounts WHERE id = '" + b1 + "'")).isOne();
        assertThat(count(0, "SELECT count(*) FROM deposits")).isOne();
        // every IBAN is registered in the shard of its own hash, whichever shard its account is in
        long accounts = count(0, "SELECT count(*) FROM accounts") + count(1, "SELECT count(*) FROM accounts");
        for (int shard = 0; shard < 2; shard++) {
            for (Map<String, Object> row : db.get(shard).queryForList("SELECT id, iban FROM accounts")) {
                String iban = (String) row.get("iban");
                assertThat(count(shards.ofKey(iban), "SELECT count(*) FROM iban_registry WHERE iban = '" + iban
                        + "' AND account_id = '" + row.get("id") + "'")).as(iban).isOne();
            }
        }
        // the directory of each shard knows the accounts of both
        assertThat(count(0, "SELECT count(*) FROM account_directory")).isEqualTo(accounts);
        assertThat(count(1, "SELECT count(*) FROM account_directory")).isEqualTo(accounts);

        mvc.perform(get("/api/v1/accounts/{id}", b1).with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(b1.toString()));
        mvc.perform(get("/api/v1/accounts").param("sort", "balance,desc").param("size", "2").with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value((int) accounts))
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.content[0].id").value(a0.toString()));
        // a client sees its own accounts of every shard
        mvc.perform(get("/api/v1/accounts").with(ua.edu.transfer.account.TestJwt.client(CLIENT2)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(
                        (int) (count(0, ownedBy(CLIENT2)) + count(1, ownedBy(CLIENT2)))));
    }

    /** Keyset listing over both shards: every account once, newest first, page after page. */
    @Test
    void scroll_walksTheAccountsOfBothShards_newestFirst_withoutGapsOrRepeats() throws Exception {
        for (int extra = 0; extra < 5; extra++) {
            opening.open(new CreateAccountRequest(CLIENT1, CurrencyCode.UAH, "more", null));
        }
        List<String> expected = new ArrayList<>();
        for (JdbcTemplate jdbc : db) {
            expected.addAll(jdbc.queryForList("SELECT id::text FROM accounts", String.class));
        }
        List<String> seen = new ArrayList<>();
        List<String> createdAt = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            var request = get("/api/v1/accounts/scroll").param("size", "3").with(operator());
            if (cursor != null) {
                request = request.param("cursor", cursor);
            }
            String body = mvc.perform(request).andExpect(status().isOk()).andExpect(jsonPath("$.partial").value(false))
                    .andReturn().getResponse().getContentAsString();
            com.fasterxml.jackson.databind.JsonNode page = mapper.readTree(body);
            page.get("content").forEach(account -> {
                seen.add(account.get("id").asText());
                createdAt.add(account.get("createdAt").asText());
            });
            cursor = page.get("nextCursor").isNull() ? null : page.get("nextCursor").asText();
            pages++;
        } while (cursor != null && pages < 20);

        assertThat(seen).containsExactlyInAnyOrderElementsOf(expected).doesNotHaveDuplicates();
        assertThat(createdAt.stream().map(Instant::parse).toList())
                .isSortedAccordingTo(java.util.Comparator.reverseOrder());
        mvc.perform(get("/api/v1/accounts/scroll").param("cursor", "not-a-cursor").with(operator()))
                .andExpect(status().isBadRequest());
    }

    @Test
    void settleAcrossShards_debitsTheSender_andTheCreditArrivesOnceInTheOtherShard() throws Exception {
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("FundsReserved");
        AccountCommand settle = command("SettleTransfer", transfer, a0, a0, b1);
        send(settle);
        assertThat(lastReply(transfer)).isEqualTo("Settled");

        // the sender's shard: debited, the credit is in transit; nothing in the beneficiary's shard yet
        assertThat(balance(0, a0)).isEqualByComparingTo("900.00");
        assertThat(count(0, "SELECT count(*) FROM outgoing_credits WHERE status = 'SENT'")).isOne();
        assertThat(count(1, "SELECT count(*) FROM ledger_entries")).isZero();
        MoneyInvariant.Result inFlight = invariant.check();
        assertThat(inFlight.balanced()).isTrue();
        assertThat(inFlight.inTransit()).isEqualByComparingTo("100.00");
        assertThat(inFlight.shards()).allSatisfy(shard -> assertThat(shard.net()).isZero());

        deliverCredits();
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE account_id = '" + b1
                + "' AND direction = 'CREDIT' AND applied_at IS NULL")).isOne();
        assertThat(count(1, "SELECT count(*) FROM incoming_credits")).isOne();

        // redelivery of the credit, of the settle command, and a new round of the settle: nothing moves twice
        redeliverCredits();
        send(settle);
        send(command("SettleTransfer", transfer, a0, a0, b1));
        assertThat(count(0, "SELECT count(*) FROM outgoing_credits")).isOne();
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isOne();
        assertThat(balance(0, a0)).isEqualByComparingTo("900.00");

        folder.foldAll();
        assertThat(balance(1, b1)).isEqualByComparingTo("100.00");
        MoneyInvariant.Result after = invariant.check();
        assertThat(after.balanced()).isTrue();
        assertThat(after.inTransit()).isZero();
        assertThat(after.activeReservations()).isZero();
        assertThat(transferState.state(transfer).assessment()).isEqualTo("COMPLETED");
    }

    /** An account opened a moment ago is not in the other shard's directory yet: the settlement reads its home shard. */
    @Test
    void settleToAnAccountNotYetInTheDirectory_readsItsHomeShard_andAnUnknownOneIsRefused() {
        UUID fresh = accountIn(1, CLIENT2); // its AccountOpened event is not applied to the directories
        assertThat(count(0, "SELECT count(*) FROM account_directory WHERE id = '" + fresh + "'")).isZero();
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, fresh));
        send(command("SettleTransfer", transfer, a0, a0, fresh));
        assertThat(lastReply(transfer)).isEqualTo("Settled");
        assertThat(count(0, "SELECT count(*) FROM account_directory WHERE id = '" + fresh + "'"))
                .as("kept in the sender's shard's copy").isOne();

        UUID unknown;
        do {
            unknown = UUID.randomUUID();
        } while (shards.of(unknown) != 1);
        UUID refused = UUID.randomUUID();
        send(command("ReserveFunds", refused, a0, a0, unknown));
        send(command("SettleTransfer", refused, a0, a0, unknown));
        assertThat(lastReply(refused)).isEqualTo("SettleFailed");
        assertThat(db.get(0).queryForObject("SELECT payload FROM outbox_events WHERE aggregate_id = ? "
                + "AND event_type = 'SettleFailed'", String.class, refused.toString())).contains("BENEFICIARY_NOT_FOUND");
    }

    @Test
    void settleInOneShard_staysAtomic() {
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, c0));
        send(command("SettleTransfer", transfer, a0, a0, c0));
        assertThat(lastReply(transfer)).isEqualTo("Settled");
        assertThat(count(0, "SELECT count(*) FROM outgoing_credits")).isZero();
        assertThat(count(0, "SELECT count(*) FROM ledger_entries WHERE account_id = '" + c0 + "' AND direction = 'CREDIT'"))
                .isOne();
        assertThat(invariant.check().balanced()).isTrue();
    }

    @Test
    void creditToAnAccountBlockedInFlight_isReturnedToTheSender() {
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, b1));
        send(command("SettleTransfer", transfer, a0, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("Settled");
        accountService.changeStatus(b1, AccountStatus.BLOCKED); // after the sender's shard checked it

        deliverCredits(); // the credit, refused, and the return it causes
        assertThat(count(1, "SELECT count(*) FROM ledger_entries")).isZero();
        assertThat(count(0, "SELECT count(*) FROM outgoing_credits WHERE status = 'RETURNED'")).isOne();
        assertThat(count(0, "SELECT count(*) FROM ledger_entries WHERE account_id = '" + a0 + "' AND direction = 'CREDIT'"
                + " AND transfer_id = '" + transfer + "'")).isOne();
        MoneyInvariant.Result result = invariant.check();
        assertThat(result.balanced()).isTrue();
        assertThat(result.inTransit()).isZero();
        folder.foldAll();
        assertThat(balance(0, a0)).isEqualByComparingTo("1000.00");
        assertThat(transferState.state(transfer).assessment()).isEqualTo("CREDIT_RETURNED");
        // the orchestrator learns it: the transfer stays COMPLETED with a returned-credit marker
        assertThat(lastReply(transfer)).isEqualTo("CreditReturned");

        redeliverCredits();
        folder.foldAll();
        assertThat(balance(0, a0)).as("the return is applied once").isEqualByComparingTo("1000.00");
        assertThat(count(0, "SELECT count(*) FROM outbox_events WHERE event_type = 'CreditReturned' AND aggregate_id = '"
                + transfer + "'")).as("reported once").isOne();
    }

    @Test
    void v1CreditAcrossShards_claimsTheReservation_releaseIsRefused_debitCompletes() {
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, b1));
        AccountCommand credit = command("CreditBeneficiary", transfer, b1, a0, b1);
        send(credit);
        assertThat(lastReply(transfer)).isEqualTo("Credited");
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isOne();
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isOne();

        send(credit); // redelivery
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isOne();
        send(command("ReleaseFunds", transfer, a0, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("ReleaseFailed");
        send(command("ConfirmDebit", transfer, a0, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("Debited");

        MoneyInvariant.Result result = invariant.check();
        assertThat(result.balanced()).as("balanced over both shards").isTrue();
        assertThat(result.shards().get(0).net()).isEqualByComparingTo("-100.00");
        assertThat(result.shards().get(1).net()).isEqualByComparingTo("100.00");
        assertThat(result.activeReservations()).isZero();
    }

    @Test
    void crossShardCreditsOfOneBatch_areProcessedTogether_andARefusalOnlyAffectsItsOwnTransfer() {
        UUID blocked = accountIn(1, CLIENT2);
        accountService.changeStatus(blocked, AccountStatus.BLOCKED);
        List<UUID> transfers = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        List<UUID> beneficiaries = List.of(b1, b1, blocked, b1);
        List<AccountCommand> reserves = new ArrayList<>();
        List<AccountCommand> credits = new ArrayList<>();
        for (int index = 0; index < transfers.size(); index++) {
            reserves.add(command("ReserveFunds", transfers.get(index), a0, a0, beneficiaries.get(index)));
            credits.add(command("CreditBeneficiary", transfers.get(index), beneficiaries.get(index), a0,
                    beneficiaries.get(index)));
        }
        send(reserves.toArray(AccountCommand[]::new));
        send(credits.toArray(AccountCommand[]::new));

        assertThat(transfers.stream().map(this::lastReply).toList())
                .containsExactly("Credited", "Credited", "CreditFailed", "Credited");
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isEqualTo(3);
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE transfer_id = '" + transfers.get(2)
                + "' AND credit_claimed_at IS NULL AND status = 'RESERVED'")).isOne();
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isEqualTo(3);

        send(credits.toArray(AccountCommand[]::new)); // the whole batch again
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isEqualTo(3);
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isEqualTo(3);
    }

    /** Cross-shard credits in a batch that also has commands of the sender's shard: their claims commit with that group. */
    @Test
    void crossShardCreditsNextToCommandsOfTheSendersShard_areClaimedWithThatGroup_andCompleteOnce() {
        List<UUID> credited = List.of(UUID.randomUUID(), UUID.randomUUID());
        send(command("ReserveFunds", credited.get(0), a0, a0, b1), command("ReserveFunds", credited.get(1), a0, a0, b1));
        List<UUID> reservedNow = List.of(UUID.randomUUID(), UUID.randomUUID());
        AccountCommand[] batch = {
                command("ReserveFunds", reservedNow.get(0), a0, a0, c0),
                command("CreditBeneficiary", credited.get(0), b1, a0, b1),
                command("ReserveFunds", reservedNow.get(1), a0, a0, c0),
                command("CreditBeneficiary", credited.get(1), b1, a0, b1)};
        send(batch);

        assertThat(reservedNow.stream().map(this::lastReply).toList()).containsOnly("FundsReserved");
        assertThat(credited.stream().map(this::lastReply).toList()).containsOnly("Credited");
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isEqualTo(2);
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isEqualTo(2);

        send(batch); // redelivery: nothing twice
        assertThat(count(1, "SELECT count(*) FROM ledger_entries WHERE direction = 'CREDIT'")).isEqualTo(2);
        assertThat(count(0, "SELECT count(*) FROM fund_reservations")).isEqualTo(4);
    }

    @Test
    void v1CreditRefusedInTheOtherShard_clearsTheClaim_andTheReservationIsReleased() {
        accountService.changeStatus(b1, AccountStatus.BLOCKED);
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, b1));
        send(command("CreditBeneficiary", transfer, b1, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("CreditFailed");
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isZero();
        assertThat(count(1, "SELECT count(*) FROM processed_messages")).as("the refusal is not marked there").isZero();

        send(command("ReleaseFunds", transfer, a0, a0, b1));
        assertThat(lastReply(transfer)).isEqualTo("FundsReleased");
        assertThat(db.get(0).queryForObject("SELECT reserved FROM accounts WHERE id = ?", BigDecimal.class, a0)).isZero();
        assertThat(invariant.check().balanced()).isTrue();
    }

    @Test
    void v2CreditAcrossShards_publishesTheNextChoreographyEvent() throws Exception {
        UUID transfer = UUID.randomUUID();
        send(command("ReserveFunds", transfer, a0, a0, b1));
        ChoreographyEvent reserved = new ChoreographyEvent(UUID.randomUUID(), "FundsReserved", transfer, a0, b1,
                new ChoreographyEvent.Money(new BigDecimal("100.00"), CurrencyCode.UAH), CLIENT1, null, Instant.now());
        choreography.onEvents(List.of(new ConsumerRecord<>("transfer.choreography", 0, offset++, transfer.toString(),
                mapper.writeValueAsString(reserved))));
        assertThat(db.get(1).queryForList("SELECT event_type FROM outbox_events WHERE topic = 'transfer.choreography'",
                String.class)).containsExactly("Credited");
        assertThat(count(0, "SELECT count(*) FROM fund_reservations WHERE credit_claimed_at IS NOT NULL")).isOne();
    }

    @Test
    void oneBatchWithCommandsOfBothShards_isProcessedPerShard() {
        UUID other = accountIn(1, CLIENT1);
        deposits.deposit(other, OPERATOR, "seed-" + other, new DepositRequest(new BigDecimal("500.00"), CurrencyCode.UAH, null));
        List<AccountCommand> batch = new ArrayList<>();
        List<UUID> transfers = new ArrayList<>();
        for (int index = 0; index < 6; index++) {
            UUID transfer = UUID.randomUUID();
            transfers.add(transfer);
            UUID source = index % 2 == 0 ? a0 : other;
            batch.add(command("ReserveFunds", transfer, source, source, index % 2 == 0 ? b1 : c0));
        }
        send(batch.toArray(AccountCommand[]::new));
        assertThat(transfers).allSatisfy(transfer -> assertThat(lastReply(transfer)).isEqualTo("FundsReserved"));
        assertThat(count(0, "SELECT count(*) FROM fund_reservations")).isEqualTo(3);
        assertThat(count(1, "SELECT count(*) FROM fund_reservations")).isEqualTo(3);
    }

    /** transfer-service counts sagas per sender shard in SQL: the SQL form must give the same shard as the Java one. */
    @Test
    void sqlShardFunction_matchesTheJavaOne() {
        for (int shardCount : new int[]{2, 3, 5}) {
            for (int sample = 0; sample < 300; sample++) {
                UUID id = UUID.randomUUID();
                Integer inSql = db.get(0).queryForObject("SELECT " + AccountShards.sql("?::uuid", shardCount),
                        Integer.class, id.toString(), id.toString());
                assertThat(inSql).as(id + " mod " + shardCount).isEqualTo(AccountShards.of(id, shardCount));
            }
        }
    }

    // ---- helpers ----

    private UUID accountIn(int shard, UUID owner) {
        while (true) {
            Account account = opening.open(new CreateAccountRequest(owner, CurrencyCode.UAH, "acc", null));
            if (shards.of(account.getId()) == shard) {
                return account.getId();
            }
        }
    }

    private AccountCommand command(String type, UUID transfer, UUID account, UUID source, UUID destination) {
        return new AccountCommand(UUID.nameUUIDFromBytes((transfer + ":" + type + ":" + UUID.randomUUID()).getBytes()),
                type, transfer, account, source, destination,
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private void send(AccountCommand... batch) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        for (AccountCommand command : batch) {
            try {
                records.add(new ConsumerRecord<>("account.commands", 0, offset++, command.accountId().toString(),
                        mapper.writeValueAsString(command)));
            } catch (Exception exception) {
                throw new IllegalStateException(exception);
            }
        }
        commands.onCommands(records);
    }

    /** The newest reply to the transfer in either shard's outbox. */
    private String lastReply(UUID transfer) {
        String latest = null;
        Instant latestAt = Instant.MIN;
        for (JdbcTemplate jdbc : db) {
            for (Map<String, Object> row : jdbc.queryForList("SELECT event_type, created_at FROM outbox_events "
                    + "WHERE topic = 'account.replies' AND aggregate_id = ? ORDER BY id", transfer.toString())) {
                Instant at = ((java.sql.Timestamp) row.get("created_at")).toInstant();
                if (!at.isBefore(latestAt)) {
                    latestAt = at;
                    latest = (String) row.get("event_type");
                }
            }
        }
        return latest;
    }

    /** Hands the not yet delivered account.credits messages of both shards to the listener, until none are left. */
    private void deliverCredits() {
        while (true) {
            List<ConsumerRecord<String, String>> records = creditRecords(false);
            if (records.isEmpty()) {
                return;
            }
            credits.onCredits(records);
        }
    }

    /** All account.credits messages again (a redelivery). */
    private void redeliverCredits() {
        credits.onCredits(creditRecords(true));
    }

    private List<ConsumerRecord<String, String>> creditRecords(boolean all) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        for (JdbcTemplate jdbc : db) {
            for (Map<String, Object> row : jdbc.queryForList(
                    "SELECT event_id, aggregate_id, payload FROM outbox_events WHERE topic = 'account.credits' ORDER BY id")) {
                String eventId = row.get("event_id").toString();
                if (all || delivered.add(eventId)) {
                    records.add(new ConsumerRecord<>("account.credits", 0, offset++, (String) row.get("aggregate_id"),
                            (String) row.get("payload")));
                }
            }
        }
        return records;
    }

    private void syncDirectory() {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        for (JdbcTemplate jdbc : db) {
            for (String payload : jdbc.queryForList(
                    "SELECT payload FROM outbox_events WHERE topic = 'account.events' ORDER BY id", String.class)) {
                records.add(new ConsumerRecord<>("account.events", 0, offset++, "k", payload));
            }
        }
        directory.onAccountEvents(records);
    }

    private BigDecimal balance(int shard, UUID account) {
        return db.get(shard).queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, account);
    }

    private long count(int shard, String sql) {
        Long value = db.get(shard).queryForObject(sql, Long.class);
        return value == null ? 0 : value;
    }

    private static String ownedBy(UUID owner) {
        return "SELECT count(*) FROM accounts WHERE owner_id = '" + owner + "'";
    }
}
