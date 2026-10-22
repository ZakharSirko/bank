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

@SpringBootTest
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
        // однаковий ключ -> та сама партиція -> порядок обробки відповідає порядку відправки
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
        send(account, payload);                       // повторна доставка
        send(account, event(marker, account, "5.00")); // маркер: коли він з'явився, дублі вже оброблені

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(repository.findByEventId(marker).isPresent()));
        assertEquals(2, repository.count(), "дубль не повинен створити другий документ");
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
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(5))) {
                if (payload.equals(r.value())) return true;
            }
            return false;
        }
    }
}