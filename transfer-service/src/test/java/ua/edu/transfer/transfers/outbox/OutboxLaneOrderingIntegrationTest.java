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
 * Outbox lanes on real PostgreSQL (selection by hash(key) mod lanes, an advisory lock per lane): several lanes publish in
 * parallel, and the events of each key still reach Kafka in write order.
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
            for (int seq = 0; seq < perKey; seq++) {           // events of different keys interleaved, as in a real outbox
                for (int keyIndex = 0; keyIndex < keys; keyIndex++) {
                    repository.save(new OutboxEvent(UUID.randomUUID(), "key-" + keyIndex, "Test", "t", String.valueOf(seq),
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
            ProducerRecord<String, String> record = inv.getArgument(0);
            String thread = Thread.currentThread().getName();
            threads.add(thread);
            threadsOfKey.computeIfAbsent(record.key(), newKey -> ConcurrentHashMap.newKeySet()).add(thread);
            sent.computeIfAbsent(record.key(),
                    newKey -> Collections.synchronizedList(new ArrayList<>())).add(Integer.valueOf(record.value()));
            // acks arrive with random delays and out of order: the lanes really overlap in time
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
        threadsOfKey.forEach((key, lanes) -> assertThat(lanes).as("lanes of " + key).hasSize(1));
        assertThat(threads).as("lanes used in parallel").hasSizeGreaterThan(1);
    }

    /**
     * Two instances of the service publish the same outbox (one publisher each, 4 lanes each): a lane is taken by one
     * instance at a time under its advisory lock, so every event is sent exactly once, each key in write order, and the
     * work is shared between the instances.
     * <p>
     * The events arrive while both instances are already polling (one transaction per round of all keys, 10 ms apart),
     * as in service: with all 600 written up front, the first instance woken could drain them before the second one's
     * first poll on a busy machine (seen in full suite runs; measured alone, the second instance's share then varied
     * from 8 to 73 %, with continuous writes 48-58 %).
     */
    @Test
    void twoInstances_shareTheLanes_eachEventIsSentOnce_inWriteOrder() throws Exception {
        int keys = 24;
        int perKey = 25;
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        Thread writer = new Thread(() -> {
            for (int seq = 0; seq < perKey; seq++) {
                int round = seq;
                tx.executeWithoutResult(status -> {
                    for (int keyIndex = 0; keyIndex < keys; keyIndex++) {
                        repository.save(new OutboxEvent(UUID.randomUUID(), "key-" + keyIndex, "Test", "t",
                                String.valueOf(round), Instant.now()));
                    }
                });
                try {
                    Thread.sleep(10);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "outbox-writer");

        Map<String, List<Integer>> sent = new ConcurrentHashMap<>();
        Map<String, Integer> sentByInstance = new ConcurrentHashMap<>();
        List<OutboxPublisher> publishers = new ArrayList<>();
        for (String instance : List.of("instance-1", "instance-2")) {
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
            when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
                ProducerRecord<String, String> record = inv.getArgument(0);
                sent.computeIfAbsent(record.key(),
                        newKey -> Collections.synchronizedList(new ArrayList<>())).add(Integer.valueOf(record.value()));
                sentByInstance.merge(instance, 1, Integer::sum);
                return CompletableFuture.<SendResult<String, String>>supplyAsync(() -> null,
                        CompletableFuture.delayedExecutor(ThreadLocalRandom.current().nextInt(3), TimeUnit.MILLISECONDS));
            });
            publishers.add(new OutboxPublisher(repository, kafka, tracing, transactionManager, 20, 1,
                    Duration.ofSeconds(5), 4));
        }
        writer.start(); // both publishers exist and are woken below while the events arrive
        try {
            Instant deadline = Instant.now().plusSeconds(30);
            while ((writer.isAlive() || unpublished() > 0) && Instant.now().isBefore(deadline)) {
                publishers.forEach(OutboxPublisher::wakeUp);
                Thread.sleep(20);
            }
        } finally {
            writer.join(5_000);
            for (OutboxPublisher publisher : publishers) {
                publisher.stop();
            }
        }

        assertThat(unpublished()).isZero();
        List<Integer> expected = new ArrayList<>();
        for (int seq = 0; seq < perKey; seq++) {
            expected.add(seq);
        }
        assertThat(sent).hasSize(keys);
        sent.forEach((key, seqs) -> assertThat(seqs).as("each event once, in write order: " + key).containsExactlyElementsOf(expected));
        assertThat(sentByInstance).as("both instances published").containsOnlyKeys("instance-1", "instance-2");
    }

    private long unpublished() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
        return count == null ? 0 : count;
    }

    /** Tables whose rows are updated right after insert keep free space on the page (V10__fillfactor.sql). */
    @Test
    void hotTables_haveRoomForSamePageUpdates() {
        for (String table : new String[]{"outbox_events", "transfers"}) {
            String options = jdbc.queryForObject("SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = ?",
                    String.class, table);
            assertTrue(options != null && options.contains("fillfactor=70"), table + ": " + options);
        }
    }
}
