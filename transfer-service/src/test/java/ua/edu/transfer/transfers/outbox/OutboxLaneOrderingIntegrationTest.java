package ua.edu.transfer.transfers.outbox;

import ua.edu.transfer.common.outbox.OutboxTracing;
import ua.edu.transfer.common.outbox.OutboxPublisher;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Смуги outbox на справжньому PostgreSQL (вибірка за hash(ключ) mod смуг, advisory-lock на смугу): кілька смуг публікують
 * паралельно, а події кожного ключа все одно йдуть у Kafka в порядку запису.
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class OutboxLaneOrderingIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    OutboxEventRepository repository;
    @Autowired
    PlatformTransactionManager transactionManager;
    @Autowired
    OutboxTracing tracing;
    @Autowired
    JdbcTemplate jdbc;

    @Test
    void parallelLanes_publishEveryKeyInWriteOrder_andEachKeyStaysInOneLane() throws Exception {
        int keys = 24;
        int perKey = 25;
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            for (int seq = 0; seq < perKey; seq++) {           // події різних ключів перемішані, як у реальному outbox
                for (int k = 0; k < keys; k++) {
                    repository.save(new OutboxEvent(UUID.randomUUID(), "key-" + k, "Test", "t", String.valueOf(seq),
                            Instant.now()));
                }
            }
        });

        Map<String, List<Integer>> sent = new ConcurrentHashMap<>();
        Map<String, Set<String>> threadsOfKey = new ConcurrentHashMap<>();
        Set<String> threads = ConcurrentHashMap.newKeySet();
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> r = inv.getArgument(0);
            String thread = Thread.currentThread().getName();
            threads.add(thread);
            threadsOfKey.computeIfAbsent(r.key(), k -> ConcurrentHashMap.newKeySet()).add(thread);
            sent.computeIfAbsent(r.key(), k -> Collections.synchronizedList(new ArrayList<>())).add(Integer.valueOf(r.value()));
            // підтвердження приходять із випадковою затримкою і не по порядку: смуги справді перекриваються в часі
            return CompletableFuture.<SendResult<String, String>>supplyAsync(() -> null,
                    CompletableFuture.delayedExecutor(ThreadLocalRandom.current().nextInt(3), TimeUnit.MILLISECONDS));
        });

        OutboxPublisher publisher = new OutboxPublisher(repository, kafka, tracing, transactionManager, 20, 50,
                Duration.ofSeconds(5), 4);
        try {
            Instant deadline = Instant.now().plusSeconds(30);
            while (unpublished() > 0 && Instant.now().isBefore(deadline)) {
                publisher.wakeUp();
                Thread.sleep(50);
            }
        } finally {
            publisher.stop();
        }

        assertThat(unpublished()).isZero();
        assertThat(sent).hasSize(keys);
        List<Integer> expected = new ArrayList<>();
        for (int seq = 0; seq < perKey; seq++) {
            expected.add(seq);
        }
        sent.forEach((key, seqs) -> assertThat(seqs).as("order of " + key).containsExactlyElementsOf(expected));
        threadsOfKey.forEach((key, t) -> assertThat(t).as("lanes of " + key).hasSize(1));
        assertThat(threads).as("lanes used in parallel").hasSizeGreaterThan(1);
    }

    private long unpublished() {
        Long n = jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
        return n == null ? 0 : n;
    }

    /** Таблиці, рядки яких оновлюються одразу після вставки, мають запас місця на сторінці (V10__fillfactor.sql). */
    @Test
    void hotTables_haveRoomForSamePageUpdates() {
        for (String table : new String[]{"outbox_events", "transfers"}) {
            String options = jdbc.queryForObject("SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = ?",
                    String.class, table);
            assertTrue(options != null && options.contains("fillfactor=70"), table + ": " + options);
        }
    }
}
