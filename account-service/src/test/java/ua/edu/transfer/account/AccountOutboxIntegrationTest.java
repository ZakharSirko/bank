package ua.edu.transfer.account;

import org.springframework.jdbc.core.JdbcTemplate;
import com.jayway.jsonpath.JsonPath;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.outbox.OutboxEvent;
import ua.edu.transfer.account.outbox.OutboxEventRepository;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.service.AccountService;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "outbox.publisher.poll-interval-ms=100")
@AutoConfigureMockMvc
@Testcontainers
class AccountOutboxIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    /** Redis for the account cache, so the test does not depend on a local Redis on 6379. */
    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    MockMvc mvc;

    /** These tests check functionality, not access: every request is made as a bank operator. */
    @BeforeEach
    void authenticateAsOperator() {
        mvc = MockMvcBuilders.webAppContextSetup(context).apply(springSecurity())
                .defaultRequest(get("/").with(TestJwt.operator())).build();
    }
    @Autowired AccountService accountService;
    @Autowired OutboxService outboxService;
    @Autowired OutboxEventRepository outbox;
    @Autowired AccountRepository accounts;
    @Autowired PlatformTransactionManager txManager;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void clean() {
        outbox.deleteAll();
        accounts.deleteAll();
    }

    private String createAccountViaApi() throws Exception {
        String body = mvc.perform(post("/api/v1/accounts").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"%s\",\"currency\":\"UAH\",\"name\":\"A\"}".formatted(UUID.randomUUID())))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return JsonPath.read(body, "$.id");
    }

    /** Reads the topic from the beginning and returns the first record with the given key. */
    private ConsumerRecord<String, String> awaitRecord(String key) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(OutboxService.ACCOUNT_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) return record;
                }
            }
        }
        return null;
    }

    @Test
    void createAccount_publishesEventToKafka_andMarksOutboxRowPublished() throws Exception {
        String id = createAccountViaApi();

        ConsumerRecord<String, String> record = awaitRecord(id);
        assertNotNull(record, "event must reach Kafka");
        assertEquals("AccountOpened",
                new String(record.headers().lastHeader("eventType").value(), StandardCharsets.UTF_8));
        assertEquals(id, JsonPath.read(record.value(), "$.id"));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertTrue(outbox.findAll().stream().allMatch(event -> event.getPublishedAt() != null)));
    }

    @Test
    void statusEvent_isEmittedOnlyWhenStatusActuallyChanges() throws Exception {
        String id = createAccountViaApi();
        for (String status : List.of("ACTIVE", "BLOCKED")) { // ACTIVE -> no-op, BLOCKED -> change
            mvc.perform(patch("/api/v1/accounts/{id}/status", id).contentType(MediaType.APPLICATION_JSON)
                    .content("{\"status\":\"%s\"}".formatted(status))).andExpect(status().isOk());
        }

        List<String> types = outbox.findAll(Sort.by("id")).stream().map(OutboxEvent::getEventType).toList();
        assertEquals(List.of("AccountOpened", "AccountStatusChanged"), types);
    }

    @Test
    void rollback_leavesNeitherAccountNorOutboxRow() {
        TransactionTemplate tx = new TransactionTemplate(txManager);
        assertThrows(IllegalStateException.class, () -> tx.executeWithoutResult(status -> {
            accountService.create(UUID.randomUUID(), "UA000000000000000000000000001",
                    new CreateAccountRequest(UUID.randomUUID(), CurrencyCode.UAH, "x", null));
            throw new IllegalStateException("boom");
        }));

        assertEquals(0, accounts.count());
        assertEquals(0, outbox.count());
    }

    @Test
    void record_outsideTransaction_isRejected() {
        Account account = Account.open(UUID.randomUUID(), "UA0", CurrencyCode.UAH, "x", null);
        assertThrows(IllegalTransactionStateException.class, () -> outboxService.record("AccountOpened", account));
    }

    /** Tables whose rows are updated right after insert keep free space on the page (V10__fillfactor.sql). */
    @Test
    void hotTables_haveRoomForSamePageUpdates() {
        for (String table : new String[]{"outbox_events", "accounts", "fund_reservations", "ledger_entries"}) {
            String options = jdbc.queryForObject("SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = ?",
                    String.class, table);
            assertTrue(options != null && options.contains("fillfactor=70"), table + ": " + options);
        }
    }
}
