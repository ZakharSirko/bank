package ua.edu.transfer.account.sharding;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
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
import ua.edu.transfer.account.messaging.ShardParking;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.DepositService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.OPERATOR;

/**
 * Shard 1's database is unreachable (container paused): its commands are parked instead of failing the batch, shard 0's
 * commands of the same batch are applied, and once shard 1 is back the parked commands are applied exactly once (also
 * when they are delivered again). Parking is captured here instead of going through Kafka.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.sharding.directory-listener.enabled=false",
        "app.credits.mode=DEFERRED", "app.credits.fold-interval-ms=3600000", "app.sharding.enabled=true",
        "spring.datasource.hikari.connection-timeout=2000", "spring.datasource.hikari.validation-timeout=1000",
        "app.sharding.breaker.open-state=500ms"})
@Testcontainers
class ShardParkingIntegrationTest {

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

    @MockBean ShardParking parking;
    @Autowired ObjectMapper mapper;
    @Autowired Shards shards;
    @Autowired AccountOpening opening;
    @Autowired DepositService deposits;
    @Autowired AccountCommandListener commands;

    final List<ConsumerRecord<String, String>> parked = new CopyOnWriteArrayList<>();
    JdbcTemplate db0;
    JdbcTemplate db1;
    long offset;
    UUID a0;
    UUID a1;
    boolean paused;

    @BeforeEach
    void setUp() {
        when(parking.parking()).thenReturn(parked::add);
        db0 = new JdbcTemplate(new DriverManagerDataSource(shard0.getJdbcUrl(), shard0.getUsername(), shard0.getPassword()));
        db1 = new JdbcTemplate(new DriverManagerDataSource(shard1.getJdbcUrl(), shard1.getUsername(), shard1.getPassword()));
        a0 = accountIn(0);
        a1 = accountIn(1);
        deposits.deposit(a0, OPERATOR, "seed-" + a0, new DepositRequest(new BigDecimal("1000.00"), CurrencyCode.UAH, null));
        deposits.deposit(a1, OPERATOR, "seed-" + a1, new DepositRequest(new BigDecimal("1000.00"), CurrencyCode.UAH, null));
    }

    @AfterEach
    void tearDown() {
        if (paused) {
            shard1.getDockerClient().unpauseContainerCmd(shard1.getContainerId()).exec();
        }
    }

    @Test
    void deadShardsCommandsAreParked_liveShardsAreApplied_andParkedOnesApplyOnceAfterRecovery() throws Exception {
        shard1.getDockerClient().pauseContainerCmd(shard1.getContainerId()).exec();
        paused = true;
        UUID first0 = UUID.randomUUID();
        UUID in1 = UUID.randomUUID();
        UUID second0 = UUID.randomUUID();
        UUID alsoIn1 = UUID.randomUUID();

        // no exception: the batch completes
        commands.onCommands(records(reserve(first0, a0), reserve(in1, a1), reserve(second0, a0), reserve(alsoIn1, a1)));

        assertThat(db0.queryForList("SELECT transfer_id FROM fund_reservations", UUID.class))
                .containsExactlyInAnyOrder(first0, second0);
        assertThat(parked).hasSize(2);

        shard1.getDockerClient().unpauseContainerCmd(shard1.getContainerId()).exec();
        paused = false;
        List<ConsumerRecord<String, String>> retry = new ArrayList<>(parked);
        applyWhenBack(retry);
        applyWhenBack(retry); // delivered again: idempotent

        assertThat(db1.queryForList("SELECT transfer_id FROM fund_reservations", UUID.class))
                .containsExactlyInAnyOrder(in1, alsoIn1);
        assertThat(db1.queryForObject("SELECT reserved FROM accounts WHERE id = ?", BigDecimal.class, a1))
                .isEqualByComparingTo("200.00");
        assertThat(db1.queryForObject("SELECT count(*) FROM outbox_events WHERE topic = 'account.replies'", Long.class))
                .as("one reply per parked command").isEqualTo(2);
    }

    /** The retry listener blocks (with backoff) until the shard answers; here the same is done by trying again. */
    private void applyWhenBack(List<ConsumerRecord<String, String>> retry) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        while (true) {
            try {
                commands.onParkedCommands(retry);
                return;
            } catch (RuntimeException stillDown) {
                if (System.currentTimeMillis() > deadline) {
                    throw stillDown;
                }
                Thread.sleep(500);
            }
        }
    }

    private UUID accountIn(int shard) {
        while (true) {
            Account account = opening.open(new CreateAccountRequest(CLIENT1, CurrencyCode.UAH, "acc", null));
            if (shards.of(account.getId()) == shard) {
                return account.getId();
            }
        }
    }

    private AccountCommand reserve(UUID transfer, UUID account) {
        return new AccountCommand(UUID.randomUUID(), "ReserveFunds", transfer, account, account, UUID.randomUUID(),
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }

    private List<ConsumerRecord<String, String>> records(AccountCommand... batch) throws Exception {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        for (AccountCommand command : batch) {
            records.add(new ConsumerRecord<>("account.commands", 0, offset++, command.accountId().toString(),
                    mapper.writeValueAsString(command)));
        }
        return records;
    }
}
