package ua.edu.transfer.transfers.outbox;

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
import ua.edu.transfer.common.outbox.OutboxPublisher;
import ua.edu.transfer.common.outbox.OutboxTracing;
import ua.edu.transfer.transfers.TestJwt;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.saga.HandleResult;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * app.persistence.deferred-inserts=true: outbox messages and history rows of a transaction are inserted together at
 * its commit (DeferredInserts). Ids follow the write order (in one transaction, across concurrent writers, through the
 * publisher lanes of two instances), a rollback leaves nothing, and saga history keeps its order.
 * The old path (one insert per row) is what every other test of this module runs.
 */
@SpringBootTest(properties = {
        "app.persistence.deferred-inserts=true",
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class DeferredInsertsIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired OutboxService outbox;
    @Autowired OutboxEventRepository repository;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired OutboxTracing tracing;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransferCommandService commands;
    @Autowired TransferSagaService saga;

    @Test
    void oneTransaction_rowsAreInsertedAtTheCommit_withIdsInWriteOrder() {
        String key = "one-tx-" + UUID.randomUUID();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            for (int seq = 0; seq < 2_500; seq++) {
                outbox.enqueue(UUID.randomUUID(), "t", key, "Test", seq);
            }
            assertThat(payloadsOf(key)).as("not in the table before the commit").isEmpty();
        });
        List<String> expected = new ArrayList<>();
        for (int seq = 0; seq < 2_500; seq++) {
            expected.add(String.valueOf(seq));
        }
        assertThat(payloadsOf(key)).as("id order = write order").containsExactlyElementsOf(expected);
    }

    @Test
    void aRollback_insertsNothing() {
        String key = "rollback-" + UUID.randomUUID();
        assertThatThrownBy(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            outbox.enqueue(UUID.randomUUID(), "t", key, "Test", 1);
            throw new IllegalStateException("business failure");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(payloadsOf(key)).isEmpty();
    }

    /** Two writers at once, each its own key in many small transactions: each key's ids follow its write order. */
    @Test
    void concurrentWriters_eachKeyInWriteOrder() throws Exception {
        List<String> keys = List.of("writer-a-" + UUID.randomUUID(), "writer-b-" + UUID.randomUUID());
        List<Thread> writers = new ArrayList<>();
        for (String key : keys) {
            writers.add(new Thread(() -> {
                TransactionTemplate tx = new TransactionTemplate(transactionManager);
                for (int round = 0; round < 100; round++) {
                    int base = round * 5;
                    tx.executeWithoutResult(status -> {
                        for (int seq = base; seq < base + 5; seq++) {
                            outbox.enqueue(UUID.randomUUID(), "t", key, "Test", seq);
                        }
                    });
                }
            }));
        }
        writers.forEach(Thread::start);
        for (Thread writer : writers) {
            writer.join(60_000);
        }
        List<String> expected = new ArrayList<>();
        for (int seq = 0; seq < 500; seq++) {
            expected.add(String.valueOf(seq));
        }
        for (String key : keys) {
            assertThat(payloadsOf(key)).as(key).containsExactlyElementsOf(expected);
        }
    }

    /** Two instances publish through the lanes while the messages are written: each once, each key in write order. */
    @Test
    void twoInstances_publishDeferredRows_onceAndInWriteOrder() throws Exception {
        jdbc.update("UPDATE outbox_events SET published_at = now() WHERE published_at IS NULL");
        int keys = 24;
        int perKey = 25;
        Map<String, List<Integer>> sent = new ConcurrentHashMap<>();
        Map<String, Integer> byInstance = new ConcurrentHashMap<>();
        List<OutboxPublisher> publishers = new ArrayList<>();
        for (String instance : List.of("instance-1", "instance-2")) {
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
            when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
                ProducerRecord<String, String> record = inv.getArgument(0);
                sent.computeIfAbsent(record.key(), newKey -> Collections.synchronizedList(new ArrayList<>()))
                        .add(Integer.valueOf(record.value()));
                byInstance.merge(instance, 1, Integer::sum);
                return CompletableFuture.<SendResult<String, String>>supplyAsync(() -> null,
                        CompletableFuture.delayedExecutor(ThreadLocalRandom.current().nextInt(3), TimeUnit.MILLISECONDS));
            });
            publishers.add(new OutboxPublisher(repository, kafka, tracing, transactionManager, 20, 1,
                    Duration.ofSeconds(5), 4));
        }
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        Thread writer = new Thread(() -> {
            for (int seq = 0; seq < perKey; seq++) {
                int round = seq;
                tx.executeWithoutResult(status -> {
                    for (int key = 0; key < keys; key++) {
                        outbox.enqueue(UUID.randomUUID(), "t", "lane-key-" + key, "Test", round);
                    }
                });
                try {
                    Thread.sleep(10);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
        writer.start();
        try {
            Instant deadline = Instant.now().plusSeconds(30);
            while ((writer.isAlive() || unpublished() > 0) && Instant.now().isBefore(deadline)) {
                publishers.forEach(OutboxPublisher::wakeUp);
                Thread.sleep(20);
            }
        } finally {
            writer.join(5_000);
            publishers.forEach(publisher -> {
                try {
                    publisher.stop();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        assertThat(unpublished()).isZero();
        List<Integer> expected = new ArrayList<>();
        for (int seq = 0; seq < perKey; seq++) {
            expected.add(seq);
        }
        assertThat(sent).hasSize(keys);
        sent.forEach((key, seqs) -> assertThat(seqs).as("each once, in write order: " + key).containsExactlyElementsOf(expected));
        assertThat(byInstance).as("both instances published").containsOnlyKeys("instance-1", "instance-2");
    }

    /** History rows of a saga, written at each commit, keep the transition order (id order = time order). */
    @Test
    void sagaHistory_keepsTheTransitionOrder() {
        UUID id = commands.create(TestJwt.CLIENT1, "key-" + UUID.randomUUID(), new CreateTransferRequest(UUID.randomUUID(),
                UUID.randomUUID(), new MoneyDto(new BigDecimal("100.00"), CurrencyCode.UAH), "test")).transfer().getId();
        for (SagaMessageType message : List.of(SagaMessageType.FRAUD_APPROVED, SagaMessageType.FUNDS_RESERVED,
                SagaMessageType.CREDITED, SagaMessageType.DEBITED)) {
            assertThat(saga.handle(UUID.randomUUID(), id, message, null)).isEqualTo(HandleResult.APPLIED);
        }
        assertThat(jdbc.queryForList("SELECT to_status FROM transfer_history WHERE transfer_id = ? ORDER BY id",
                String.class, id)).containsExactly("FRAUD_CHECK", "RESERVING", "CREDITING", "COMPLETING", "COMPLETED");
    }

    private List<String> payloadsOf(String key) {
        return jdbc.queryForList("SELECT payload FROM outbox_events WHERE message_key = ? ORDER BY id", String.class, key);
    }

    private long unpublished() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
        return count == null ? 0 : count;
    }
}
