package ua.edu.transfer.account.sharding;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.messaging.AccountCommandListener;
import ua.edu.transfer.account.messaging.AccountDirectoryListener;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.CreditFolder;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.DepositService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.CLIENT2;
import static ua.edu.transfer.account.TestJwt.OPERATOR;
import static ua.edu.transfer.account.TestJwt.operator;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Shard 1's database is unreachable (its container paused): work on shard 0 goes on. Short connect and socket timeouts
 * make the calls to the paused database fail within seconds.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.sharding.directory-listener.enabled=false",
        "app.credits.mode=DEFERRED", "app.credits.fold-interval-ms=3600000", "app.sharding.enabled=true",
        "spring.datasource.hikari.connection-timeout=2000", "spring.datasource.hikari.validation-timeout=1000",
        // the failure path without parking (ShardParkingIntegrationTest covers parking)
        "app.sharding.park-unreachable=false"})
@Testcontainers
class ShardOutageIntegrationTest {

    static final String TIMEOUTS = "&connectTimeout=2&socketTimeout=3";

    @Container
    static PostgreSQLContainer<?> shard0 = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static PostgreSQLContainer<?> shard1 = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("app.sharding.urls", () -> shard0.getJdbcUrl() + TIMEOUTS + "," + shard1.getJdbcUrl() + TIMEOUTS);
        registry.add("spring.datasource.url", shard0::getJdbcUrl);
        registry.add("spring.datasource.username", shard0::getUsername);
        registry.add("spring.datasource.password", shard0::getPassword);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired ObjectMapper mapper;
    @Autowired Shards shards;
    @Autowired AccountOpening opening;
    @Autowired DepositService deposits;
    @Autowired AccountCommandListener commands;
    @Autowired AccountDirectoryListener directory;
    @Autowired CreditFolder folder;
    @Autowired MeterRegistry meters;
    @Autowired WebApplicationContext context;

    JdbcTemplate db0;
    MockMvc mvc;
    long offset;
    UUID a0;
    UUID c0;
    UUID a1;
    boolean paused;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity()).build();
        db0 = new JdbcTemplate(new DriverManagerDataSource(shard0.getJdbcUrl(), shard0.getUsername(), shard0.getPassword()));
        a0 = accountIn(0, CLIENT1);
        c0 = accountIn(0, CLIENT2);
        a1 = accountIn(1, CLIENT1);
        deposits.deposit(a0, OPERATOR, "seed-" + a0, new DepositRequest(new BigDecimal("1000.00"), CurrencyCode.UAH, null));
        deposits.deposit(a1, OPERATOR, "seed-" + a1, new DepositRequest(new BigDecimal("1000.00"), CurrencyCode.UAH, null));
    }

    @AfterEach
    void tearDown() {
        if (paused) {
            shard1.getDockerClient().unpauseContainerCmd(shard1.getContainerId()).exec();
            paused = false;
        }
    }

    @Test
    void withOneShardDown_theOtherShardStillProcessesCommands_foldsCredits_andGetsDirectoryUpdates() throws Exception {
        UUID settled = UUID.randomUUID();
        send(command("ReserveFunds", settled, a0, c0));
        send(command("SettleTransfer", settled, a0, c0)); // a pending credit for c0, not folded yet
        pauseShard1();

        // a batch with commands of both shards: shard 0's are processed, the first of shard 1 is reported
        UUID first0 = UUID.randomUUID();
        UUID in1 = UUID.randomUUID();
        UUID second0 = UUID.randomUUID();
        BatchListenerFailedException failure = catchThrowableOfType(() -> send(command("ReserveFunds", first0, a0, c0),
                command("ReserveFunds", in1, a1, c0), command("ReserveFunds", second0, a0, c0)),
                BatchListenerFailedException.class);
        assertThat(failure.getIndex()).isOne();
        assertThat(db0.queryForList("SELECT transfer_id FROM fund_reservations WHERE status = 'RESERVED'", UUID.class))
                .containsExactlyInAnyOrder(first0, second0);

        // folding: shard 1 fails, shard 0 is folded all the same
        folder.scheduledFold();
        assertThat(db0.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, c0))
                .isEqualByComparingTo("100.00");

        // the directory: shard 0 is updated even though the batch fails (and is retried) because of shard 1
        List<ConsumerRecord<String, String>> events = new ArrayList<>();
        for (String payload : db0.queryForList("SELECT payload FROM outbox_events WHERE topic = 'account.events'",
                String.class)) {
            events.add(new ConsumerRecord<>("account.events", 0, offset++, "k", payload));
        }
        assertThat(catchThrowableOfType(() -> directory.onAccountEvents(events), RuntimeException.class)).isNotNull();
        assertThat(db0.queryForObject("SELECT count(*) FROM account_directory WHERE id IN (?, ?)", Long.class, a0, c0))
                .isEqualTo(2);

        // HTTP (deposits always reach the database): once the breaker of shard 1 is open its accounts get 503 at once;
        // shard 0's accounts are served
        int status = 0;
        long lastMillis = 0;
        for (int attempt = 0; attempt < 10 && status != 503; attempt++) {
            long start = System.nanoTime();
            status = mvc.perform(deposit(a1, "outage-" + attempt)).andReturn().getResponse().getStatus();
            lastMillis = (System.nanoTime() - start) / 1_000_000;
        }
        assertThat(status).isEqualTo(503);
        assertThat(lastMillis).as("refused without waiting for a connection").isLessThan(1_000);
        mvc.perform(deposit(a0, "outage-ok")).andExpect(status().isCreated());

        // lists: shard 0's accounts with an explicit marker that shard 1 is missing
        mvc.perform(get("/api/v1/accounts").with(operator()))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Partial-Results", "shards=1"))
                .andExpect(jsonPath("$.content[*].id", hasItems(a0.toString(), c0.toString())))
                .andExpect(jsonPath("$.content[*].id", not(hasItem(a1.toString()))));
        mvc.perform(get("/api/v1/accounts/scroll").with(operator()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.partial").value(true))
                .andExpect(jsonPath("$.unavailableShards[0]").value(1));

        // per-shard outbox gauges: the paused shard reports no data instead of a misleading zero
        assertThat(meters.get("bank.outbox.pending").tag("shard", "0").gauge().value()).isNotNaN();
        assertThat(meters.get("bank.outbox.pending").tag("shard", "1").gauge().value()).isNaN();
    }

    private MockHttpServletRequestBuilder deposit(UUID account, String key) {
        return post("/api/v1/accounts/{id}/deposits", account).with(operator()).header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).content("{\"amount\": 10.00, \"currency\": \"UAH\"}");
    }

    private void pauseShard1() {
        shard1.getDockerClient().pauseContainerCmd(shard1.getContainerId()).exec();
        paused = true;
    }

    private UUID accountIn(int shard, UUID owner) {
        while (true) {
            Account account = opening.open(new CreateAccountRequest(owner, CurrencyCode.UAH, "acc", null));
            if (shards.of(account.getId()) == shard) {
                return account.getId();
            }
        }
    }

    private AccountCommand command(String type, UUID transfer, UUID source, UUID destination) {
        return new AccountCommand(UUID.randomUUID(), type, transfer, source, source, destination,
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private void send(AccountCommand... batch) throws Exception {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        for (AccountCommand command : batch) {
            records.add(new ConsumerRecord<>("account.commands", 0, offset++, command.accountId().toString(),
                    mapper.writeValueAsString(command)));
        }
        commands.onCommands(records);
    }
}
