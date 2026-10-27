package ua.edu.transfer.history;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.history.repository.TransactionRepository;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = "app.cache.enabled=false") // no Redis: only Kafka consumption is checked
@Testcontainers
class TransactionKafkaIntegrationTest {

    @Container
    @ServiceConnection
    static MongoDBContainer mongodb = new MongoDBContainer("mongo:7.0");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Autowired KafkaTemplate<String, String> kafkaTemplate;
    @Autowired TransactionRepository repository;
    @Value("${app.kafka.topics.transaction-events}") String topic;

    @BeforeEach
    void clean() {
        repository.deleteAll();
    }

    private static String event(UUID eventId, UUID accountId, String amount) {
        return """
                {"eventId":"%s","transferId":"%s","accountId":"%s","direction":"DEBIT",
                 "amount":{"value":%s,"currency":"UAH"},"category":"TRANSFER"}
                """.formatted(eventId, UUID.randomUUID(), accountId, amount);
    }

    private void send(UUID account, String payload) throws Exception {
        // same key -> same partition -> processing order matches sending order
        kafkaTemplate.send(topic, account.toString(), payload).get();
    }

    @Test
    void consumesEvent_andStoresDocument() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID account = UUID.randomUUID();

        send(account, event(eventId, account, "100.00"));

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(repository.findByEventId(eventId).isPresent()));
    }

    @Test
    void redelivery_isIdempotent() throws Exception {
        UUID account = UUID.randomUUID();
        UUID duplicated = UUID.randomUUID();
        UUID marker = UUID.randomUUID();
        String payload = event(duplicated, account, "100.00");

        send(account, payload);
        send(account, payload);                       // redelivery
        send(account, event(marker, account, "5.00")); // marker: once it appears, the duplicates have been processed

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(repository.findByEventId(marker).isPresent()));
        assertEquals(2, repository.count(), "a duplicate must not create a second document");
    }

    /** Contract with account-service: exactly the JSON (TransactionBookedEvent) its outbox publishes. */
    @Test
    void consumesBookingEvent_inAccountServiceFormat() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID transfer = UUID.randomUUID();
        UUID account = UUID.randomUUID();
        String booking = """
                {"eventId":"%s","transferId":"%s","accountId":"%s","direction":"CREDIT",
                 "amount":{"value":300.0000,"currency":"UAH"},
                 "counterparty":{"name":"Main","iban":"UA213223130000026007233566001"},
                 "category":"TRANSFER","tags":[],"bookedAt":"2026-10-22T10:15:30.123456Z",
                 "ownerId":"11111111-1111-1111-1111-111111111111"}
                """.formatted(eventId, transfer, account);

        send(account, booking);
        send(account, booking); // a re-send from the outbox (at-least-once)

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(repository.findByEventId(eventId).isPresent()));
        var stored = repository.findByEventId(eventId).orElseThrow();
        assertEquals(transfer, stored.transferId());
        assertEquals("UA213223130000026007233566001", stored.counterparty().iban());
        assertEquals(0, new java.math.BigDecimal("300").compareTo(stored.amount().value()));
        assertEquals(TestJwt.CLIENT1, stored.ownerId());
        assertEquals(1, repository.count());
    }

    @Test
    void poisonMessage_goesToDlt_andDoesNotBlockPartition() throws Exception {
        UUID account = UUID.randomUUID();
        UUID after = UUID.randomUUID();
        String poison = "{not json";

        send(account, poison);
        send(account, event(after, account, "7.00"));

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(repository.findByEventId(after).isPresent()));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertTrue(dltContains(poison)));
    }

    private boolean dltContains(String payload) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic + ".DLT"));
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(5))) {
                if (payload.equals(record.value())) return true;
            }
            return false;
        }
    }
}