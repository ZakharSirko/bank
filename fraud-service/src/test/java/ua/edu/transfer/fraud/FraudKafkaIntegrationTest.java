package ua.edu.transfer.fraud;

import com.jayway.jsonpath.JsonPath;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.fraud.domain.BlockedAccount;
import ua.edu.transfer.fraud.domain.Decision;
import ua.edu.transfer.common.messaging.ProcessedMessageCleanup;
import ua.edu.transfer.fraud.repository.BlockedAccountRepository;
import ua.edu.transfer.fraud.repository.FraudCheckRepository;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Contract with transfer-service over real Kafka: CheckFraud (CommandMessage format) -> decision on fraud.events (the
 * format ReplyMessage reads), idempotency, velocity, learning from TransferCompleted, blocklist. The clock is fixed at
 * daytime in Kyiv so the night rule does not affect the results.
 */
@SpringBootTest(properties = "outbox.publisher.poll-interval-ms=100")
@Import(FraudKafkaIntegrationTest.FixedClock.class)
@Testcontainers
class FraudKafkaIntegrationTest {

    @TestConfiguration
    static class FixedClock {
        @Bean
        @Primary
        Clock fixedClock() {
            return Clock.fixed(Instant.parse("2026-10-24T09:00:00Z"), ZoneOffset.UTC);
        }
    }

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired FraudCheckRepository checks;
    @Autowired BlockedAccountRepository blocklist;
    @Autowired JdbcTemplate jdbc;
    @Autowired ProcessedMessageCleanup cleanup;
    @Autowired io.micrometer.core.instrument.MeterRegistry meters;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE fraud_checks, known_recipients, blocked_accounts, processed_messages, outbox_events");
    }

    /** JSON in the CommandMessage format of transfer-service. */
    static String command(UUID transfer, UUID initiator, UUID source, UUID destination, String amount) {
        UUID commandId = UUID.nameUUIDFromBytes((transfer + ":CheckFraud").getBytes(StandardCharsets.UTF_8));
        return """
                {"commandId":"%s","commandType":"CheckFraud","transferId":"%s","accountId":"%s",
                 "sourceAccountId":"%s","destinationAccountId":"%s","amount":{"value":%s,"currency":"UAH"},
                 "attempt":0,"issuedAt":"2026-10-24T09:00:00Z","initiatorId":"%s"}
                """.formatted(commandId, transfer, source, source, destination, amount, initiator);
    }

    void send(UUID transfer, String json) throws Exception {
        kafkaTemplate.send("fraud.commands", transfer.toString(), json).get();
    }

    /**
     * Replies for a transfer from fraud.events (read from the start of the topic, plus a second for possible duplicates).
     */
    List<ConsumerRecord<String, String>> replies(UUID transfer, int expected) {
        return records("fraud.events", transfer, expected);
    }

    List<ConsumerRecord<String, String>> records(String topic, UUID transfer, int expected) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (found.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(record -> { if (transfer.toString().equals(record.key())) found.add(record); });
            }
            consumer.poll(Duration.ofMillis(1_000)).forEach(record -> { if (transfer.toString().equals(record.key())) found.add(record); });
        }
        assertThat(found).as("replies for %s", transfer).hasSizeGreaterThanOrEqualTo(expected);
        return found;
    }

    ConsumerRecord<String, String> check(UUID initiator, UUID source, UUID destination, String amount) throws Exception {
        UUID transfer = UUID.randomUUID();
        send(transfer, command(transfer, initiator, source, destination, amount));
        return replies(transfer, 1).get(0);
    }

    @Test
    void ordinaryTransfer_isApproved_andRecorded() throws Exception {
        UUID transfer = UUID.randomUUID();
        send(transfer, command(transfer, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "300.00"));

        ConsumerRecord<String, String> reply = replies(transfer, 1).get(0);
        assertThat((String) JsonPath.read(reply.value(), "$.eventType")).isEqualTo("FraudApproved");
        assertThat((String) JsonPath.read(reply.value(), "$.transferId")).isEqualTo(transfer.toString());
        assertThat((String) JsonPath.read(reply.value(), "$.eventId")).isNotBlank();
        assertThat((Object) JsonPath.read(reply.value(), "$.reason")).isNull();
        assertThat(checks.findById(transfer)).get().satisfies(check -> {
            assertThat(check.getDecision()).isEqualTo(Decision.APPROVE);
            assertThat(check.getScore()).isZero();
        });
    }

    @Test
    void largeAmountToNewRecipient_goesToReview_withReasonForTransferService() throws Exception {
        ConsumerRecord<String, String> reply = check(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "60000.00");

        assertThat((String) JsonPath.read(reply.value(), "$.eventType")).isEqualTo("FraudReview");
        assertThat((String) JsonPath.read(reply.value(), "$.reason")).isEqualTo("FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90");
        assertThat((Integer) JsonPath.read(reply.value(), "$.score")).isEqualTo(90);
        assertThat((List<String>) JsonPath.read(reply.value(), "$.rules")).containsExactly("LARGE_AMOUNT", "NEW_RECIPIENT");
    }

    @Test
    void veryLargeAmount_isRejected() throws Exception {
        double rejectsBefore = meters.counter("bank.fraud.decisions", "decision", "REJECT").count();
        double hitsBefore = meters.counter("bank.fraud.rule.hits", "rule", "VERY_LARGE_AMOUNT").count();
        ConsumerRecord<String, String> reply = check(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "600000.00");

        assertThat(meters.counter("bank.fraud.decisions", "decision", "REJECT").count()).isEqualTo(rejectsBefore + 1);
        assertThat(meters.counter("bank.fraud.rule.hits", "rule", "VERY_LARGE_AMOUNT").count()).isEqualTo(hitsBefore + 1);

        assertThat((String) JsonPath.read(reply.value(), "$.eventType")).isEqualTo("FraudRejected");
        assertThat((String) JsonPath.read(reply.value(), "$.reason")).startsWith("FRAUD_REJECT:VERY_LARGE_AMOUNT");
    }

    @Test
    void redeliveredCommand_isCheckedAndAnsweredOnce() throws Exception {
        UUID transfer = UUID.randomUUID();
        String json = command(transfer, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "100.00");
        send(transfer, json);
        send(transfer, json); // orchestrator retry after a timeout: the same commandId

        assertThat(replies(transfer, 1)).hasSize(1);
        assertThat(checks.count()).isEqualTo(1);
    }

    @Test
    void eleventhTransferOfInitiatorInWindow_triggersFrequency() throws Exception {
        UUID initiator = UUID.randomUUID();
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        for (int index = 0; index < 10; index++) {
            assertThat((String) JsonPath.read(check(initiator, source, destination, "10.00").value(), "$.eventType"))
                    .isEqualTo("FraudApproved");
        }
        ConsumerRecord<String, String> eleventh = check(initiator, source, destination, "10.00");

        assertThat((String) JsonPath.read(eleventh.value(), "$.eventType")).isEqualTo("FraudReview");
        assertThat((String) JsonPath.read(eleventh.value(), "$.reason")).isEqualTo("FRAUD_REVIEW:HIGH_FREQUENCY;score=50");
        // another initiator at the same moment is unaffected
        assertThat((String) JsonPath.read(check(UUID.randomUUID(), source, destination, "10.00").value(), "$.eventType"))
                .isEqualTo("FraudApproved");
    }

    @Test
    void rejectedAttempt_doesNotCountTowardsWindowVolume() throws Exception {
        UUID initiator = UUID.randomUUID();
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        assertThat((String) JsonPath.read(check(initiator, source, destination, "600000").value(), "$.eventType"))
                .isEqualTo("FraudRejected");

        // the 600 000 was not debited: the next 30 000 (+ 30 000) stay within the volume limit of 100 000 per window
        ConsumerRecord<String, String> next = check(initiator, source, destination, "30000");
        assertThat((List<String>) JsonPath.read(next.value(), "$.rules")).doesNotContain("HIGH_VOLUME");
        assertThat((List<String>) JsonPath.read(check(initiator, source, destination, "30000").value(), "$.rules"))
                .doesNotContain("HIGH_VOLUME");
        // but all three attempts count in the velocity window
        assertThat(checks.countRecent(initiator, Instant.parse("2026-10-24T08:50:00Z"), UUID.randomUUID())).isEqualTo(3);
    }

    @Test
    void completedTransfer_makesRecipientKnown() throws Exception {
        UUID initiator = UUID.randomUUID();
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        // 15 000 to a new recipient: only NEW_RECIPIENT (30), no large amount and no window volume breach
        assertThat((String) JsonPath.read(check(initiator, source, destination, "15000").value(), "$.reason")).isNull();
        assertThat(checks.findAll()).singleElement().satisfies(check -> assertThat(check.getRules()).isEqualTo("NEW_RECIPIENT:30"));

        kafkaTemplate.send("transfer.events", UUID.randomUUID().toString(), """
                {"eventId":"%s","eventType":"TransferCompleted","transferId":"%s","sourceAccountId":"%s",
                 "destinationAccountId":"%s","amount":{"value":100,"currency":"UAH"},"status":"COMPLETED",
                 "occurredAt":"2026-10-24T08:00:00Z","initiatorId":"%s"}
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), source, destination, initiator)).get();
        await().atMost(Duration.ofSeconds(20)).until(() -> jdbc.queryForObject(
                "SELECT count(*) FROM known_recipients WHERE initiator_key = ?", Integer.class, initiator) == 1);

        ConsumerRecord<String, String> again = check(initiator, source, destination, "15000");
        assertThat((Integer) JsonPath.read(again.value(), "$.score")).isZero(); // the recipient is known now
    }

    @Test
    void choreography_transferRequested_isChecked_andDecisionIsPublishedAsEvent() throws Exception {
        UUID transfer = UUID.randomUUID();
        UUID source = UUID.randomUUID();
        UUID destination = UUID.randomUUID();
        kafkaTemplate.send("transfer.choreography", transfer.toString(), """
                {"eventId":"%s","eventType":"TransferRequested","transferId":"%s","sourceAccountId":"%s",
                 "destinationAccountId":"%s","amount":{"value":600000,"currency":"UAH"},
                 "initiatorId":"%s","reason":null,"occurredAt":"2026-10-24T09:00:00Z"}
                """.formatted(UUID.randomUUID(), transfer, source, destination, UUID.randomUUID())).get();

        ConsumerRecord<String, String> decision = records("transfer.choreography", transfer, 2).stream()
                .filter(record -> !record.value().contains("TransferRequested")).findFirst().orElseThrow();
        assertThat((String) JsonPath.read(decision.value(), "$.eventType")).isEqualTo("FraudRejected");
        assertThat((String) JsonPath.read(decision.value(), "$.reason")).startsWith("FRAUD_REJECT:VERY_LARGE_AMOUNT");
        assertThat((String) JsonPath.read(decision.value(), "$.destinationAccountId")).isEqualTo(destination.toString());
        assertThat(checks.findById(transfer)).isPresent();         // the same check log as for v1/v3
        assertThat(records("fraud.events", transfer, 0)).isEmpty(); // nothing for the orchestrator
    }

    @Test
    void processedMessages_olderThanRetention_arePurged() {
        UUID old = UUID.randomUUID();
        UUID fresh = UUID.randomUUID();
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '8 days')", old);
        jdbc.update("INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES ('test', ?, now() - interval '1 day')", fresh);

        assertThat(cleanup.purge()).isEqualTo(1); // default retention: 7 days
        assertThat(jdbc.queryForList("SELECT message_id FROM processed_messages WHERE consumer = 'test'", UUID.class))
                .containsExactly(fresh);
    }

    @Test
    void blocklistedDestination_isRejected() throws Exception {
        UUID mule = UUID.randomUUID();
        blocklist.save(new BlockedAccount(mule, "money mule", "admin", Instant.now()));

        ConsumerRecord<String, String> reply = check(UUID.randomUUID(), UUID.randomUUID(), mule, "1.00");

        assertThat((String) JsonPath.read(reply.value(), "$.eventType")).isEqualTo("FraudRejected");
        assertThat((String) JsonPath.read(reply.value(), "$.reason")).isEqualTo("FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");
    }
}
