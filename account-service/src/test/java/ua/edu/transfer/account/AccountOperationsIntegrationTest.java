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
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ua.edu.transfer.account.TestJwt.*;

/** Operator deposits and a transfer's state on the account side (ACTION_REQUIRED reconciliation). */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false"})
@Testcontainers
class AccountOperationsIntegrationTest {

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
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
        jdbc.execute("TRUNCATE deposits, processed_messages, outbox_events, ledger_entries, fund_reservations, accounts CASCADE");
    }

    private UUID account(UUID owner, String currency) throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").with(operator()).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"%s\",\"name\":\"Main\"}".formatted(owner, currency)))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return UUID.fromString(JsonPath.read(body, "$.id"));
    }

    private org.springframework.test.web.servlet.ResultActions deposit(UUID account, String key, String json) throws Exception {
        var request = post("/api/v1/accounts/{id}/deposits", account).with(operator())
                .contentType(MediaType.APPLICATION_JSON).content(json);
        return mvc.perform(key == null ? request : request.header("Idempotency-Key", key));
    }

    // ---------- deposits ----------

    @Test
    void deposit_creditsBalance_booksLedger_andPublishesDepositForHistory() throws Exception {
        UUID acc = account(CLIENT1, "UAH");
        mvc.perform(get("/api/v1/accounts/{id}", acc).with(client(CLIENT1)))      // cached with zero
                .andExpect(jsonPath("$.balance").value(0.0));

        deposit(acc, "dep-1", "{\"amount\":1000.00,\"currency\":\"UAH\",\"comment\":\"cash desk #3\"}")
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.accountId").value(acc.toString()))
                .andExpect(jsonPath("$.amount").value(1000.0))
                .andExpect(jsonPath("$.createdBy").value(OPERATOR.toString()));

        mvc.perform(get("/api/v1/accounts/{id}", acc).with(client(CLIENT1)))      // evicted after the commit
                .andExpect(jsonPath("$.balance").value(1000.0));
        assertEquals("CREDIT", jdbc.queryForObject(
                "SELECT direction FROM ledger_entries WHERE account_id = ?", String.class, acc));
        String event = jdbc.queryForObject(
                "SELECT payload FROM outbox_events WHERE event_type = 'TransactionBooked'", String.class);
        assertEquals("DEPOSIT", JsonPath.read(event, "$.category"));
        assertEquals(CLIENT1.toString(), JsonPath.read(event, "$.ownerId"));
    }

    @Test
    void deposit_isIdempotentPerOperatorKey() throws Exception {
        UUID acc = account(CLIENT1, "UAH");
        String body = "{\"amount\":250.00,\"currency\":\"UAH\"}";

        String first = deposit(acc, "dep-2", body).andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        deposit(acc, "dep-2", body)
                .andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"))
                .andExpect(jsonPath("$.id").value((String) JsonPath.read(first, "$.id")));
        deposit(acc, "dep-2", "{\"amount\":300.00,\"currency\":\"UAH\"}").andExpect(status().isConflict());

        assertEquals(0, new BigDecimal("250").compareTo(
                jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, acc)));
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM deposits", Integer.class));
    }

    @Test
    void deposit_isValidated_andOnlyForStaff() throws Exception {
        UUID acc = account(CLIENT1, "UAH");
        String ok = "{\"amount\":10.00,\"currency\":\"UAH\"}";

        deposit(acc, null, ok).andExpect(status().isBadRequest());                                   // no key
        deposit(acc, "k1", "{\"amount\":0,\"currency\":\"UAH\"}").andExpect(status().isBadRequest());
        deposit(acc, "k2", "{\"amount\":10.00,\"currency\":\"USD\"}").andExpect(status().isBadRequest());
        deposit(UUID.randomUUID(), "k3", ok).andExpect(status().isNotFound());
        mvc.perform(post("/api/v1/accounts/{id}/deposits", acc).with(client(CLIENT1)).header("Idempotency-Key", "k4")
                .contentType(MediaType.APPLICATION_JSON).content(ok)).andExpect(status().isForbidden());

        mvc.perform(patch("/api/v1/accounts/{id}/status", acc).with(operator()).contentType(MediaType.APPLICATION_JSON)
                .content("{\"status\":\"BLOCKED\"}")).andExpect(status().isOk());
        deposit(acc, "k5", ok).andExpect(status().isConflict());
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM deposits", Integer.class));
    }

    // ---------- transfer state for reconciliation ----------

    @Test
    void transferState_showsReservationAndBookings_withSuggestedResolution() throws Exception {
        UUID source = account(CLIENT1, "UAH");
        UUID destination = account(CLIENT2, "UAH");
        deposit(source, "seed", "{\"amount\":500.00,\"currency\":\"UAH\"}").andExpect(status().isCreated());
        UUID transfer = UUID.randomUUID();
        handler.handle(command(transfer, "ReserveFunds", source));
        handler.handle(command(transfer, "CreditBeneficiary", destination));

        mvc.perform(get("/api/v1/accounts/transfer-state/{id}", transfer).with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reservation.status").value("RESERVED"))
                .andExpect(jsonPath("$.reservation.accountId").value(source.toString()))
                .andExpect(jsonPath("$.ledger.length()").value(1))
                .andExpect(jsonPath("$.ledger[0].direction").value("CREDIT"))
                .andExpect(jsonPath("$.assessment").value("CREDITED_NOT_DEBITED"))
                .andExpect(jsonPath("$.suggestedResolution").value("COMPLETE"));

        mvc.perform(get("/api/v1/accounts/transfer-state/{id}", UUID.randomUUID()).with(operator()))
                .andExpect(jsonPath("$.assessment").value("NOTHING_BOOKED"))
                .andExpect(jsonPath("$.suggestedResolution").value("ROLLBACK"));
        mvc.perform(get("/api/v1/accounts/transfer-state/{id}", transfer).with(client(CLIENT1)))
                .andExpect(status().isForbidden());
    }

    private static AccountCommand command(UUID transfer, String type, UUID account) {
        return new AccountCommand(UUID.nameUUIDFromBytes((transfer + ":" + type).getBytes(StandardCharsets.UTF_8)),
                type, transfer, account, null, null, new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH),
                0, Instant.now(), CLIENT1); // the transfer's initiator: the owner of the source account
    }
}
