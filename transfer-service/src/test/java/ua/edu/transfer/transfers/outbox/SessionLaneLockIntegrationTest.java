package ua.edu.transfer.transfers.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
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

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * outbox.publisher.session-lane-lock: a lane is held by a session advisory lock on a connection of its own, and no
 * transaction is open while acks are awaited. Two instances share the lanes (each event once, each key in write order),
 * also when one of them still uses the transaction-scoped lock; a lane whose holder's session ends is taken over.
 * The transaction-scoped lock is what OutboxLaneOrderingIntegrationTest runs.
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class SessionLaneLockIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired OutboxEventRepository repository;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired OutboxTracing tracing;
    @Autowired JdbcTemplate jdbc;
    @Autowired DataSource dataSource;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE outbox_events");
    }

    @Test
    void twoInstancesWithSessionLocks_shareTheLanes_eachEventOnce_inWriteOrder() throws Exception {
        assertSharedOnceInOrder(true, true);
    }

    /** A rolling switch: one instance on the transaction-scoped lock, one on the session lock (same key space). */
    @Test
    void anInstanceOnTheTransactionLock_andOneOnTheSessionLock_excludeEachOther() throws Exception {
        assertSharedOnceInOrder(false, true);
    }

    /** While acks are awaited: the session lock is held and no transaction is open (the old mode keeps one open). */
    @Test
    void whileAcksAreAwaited_noTransactionIsOpen() throws Exception {
        assertThat(openTransactionWhileAwaitingAcks(true)).as("session lock").isZero();
        jdbc.execute("TRUNCATE outbox_events");
        assertThat(openTransactionWhileAwaitingAcks(false)).as("transaction-scoped lock").isPositive();
    }

    /**
     * The instance holding a lane loses its session (it died, or its connection was cut) while its sends are unanswered:
     * PostgreSQL releases the lock, the other instance takes the lane and publishes every event in write order; the
     * first instance marks nothing (no ack) and does not return a connection holding a lock to the pool.
     */
    @Test
    void aLaneWhoseHolderLosesItsSession_isTakenOver() throws Exception {
        String key = "takeover-" + UUID.randomUUID();
        write(key, 10);
        // instance 1: Kafka answers nothing for 2 s, then fails every send
        OutboxPublisher stuck = publisher(record -> CompletableFuture.<SendResult<String, String>>supplyAsync(() -> {
            throw new IllegalStateException("broker down");
        }, CompletableFuture.delayedExecutor(2, TimeUnit.SECONDS)), true, new CopyOnWriteArrayList<>());
        List<Integer> sentBySecond = new CopyOnWriteArrayList<>();
        OutboxPublisher second = null;
        try {
            stuck.wakeUp();
            Integer holder = awaitLaneLockHolder(laneOf(key));
            assertThat(holder).as("instance 1 holds the lane").isNotNull();
            jdbc.queryForObject("SELECT pg_terminate_backend(?)", Boolean.class, holder);

            second = publisher(record -> acked(), true, sentBySecond);
            Instant deadline = Instant.now().plusSeconds(20);
            while (unpublished() > 0 && Instant.now().isBefore(deadline)) {
                second.wakeUp();
                Thread.sleep(50);
            }
        } finally {
            stuck.stop();
            if (second != null) {
                second.stop();
            }
        }
        assertThat(unpublished()).isZero();
        assertThat(sentBySecond).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        Thread.sleep(2_500); // instance 1's sends have failed by now and its pass has ended
        assertThat(advisoryLocks()).as("no lane lock left behind").isZero();
    }

    private void assertSharedOnceInOrder(boolean firstOnSessionLock, boolean secondOnSessionLock) throws Exception {
        int keys = 24;
        int perKey = 25;
        Map<String, List<Integer>> sent = new ConcurrentHashMap<>();
        Map<String, Integer> byInstance = new ConcurrentHashMap<>();
        List<OutboxPublisher> publishers = new ArrayList<>();
        boolean[] modes = {firstOnSessionLock, secondOnSessionLock};
        for (int index = 0; index < 2; index++) {
            String instance = "instance-" + (index + 1);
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
            OutboxPublisher publisher = new OutboxPublisher(repository, kafka, tracing, transactionManager, 20, 1,
                    Duration.ofSeconds(5), 4);
            publishers.add(modes[index] ? publisher.withSessionLaneLock(dataSource) : publisher);
        }
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        Thread writer = new Thread(() -> {
            for (int seq = 0; seq < perKey; seq++) {
                int round = seq;
                tx.executeWithoutResult(status -> {
                    for (int key = 0; key < keys; key++) {
                        repository.save(new OutboxEvent(UUID.randomUUID(), "lane-key-" + key, "Test", "t",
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
        sent.forEach((key, seqs) -> assertThat(seqs).as("each once, in write order: " + key).containsExactlyElementsOf(expected));
        assertThat(byInstance).as("both instances published").containsOnlyKeys("instance-1", "instance-2");
        assertThat(advisoryLocks()).as("no lane lock left behind").isZero();
    }

    /** Sessions idle in a transaction while the only send of a pass waits for its ack. */
    private long openTransactionWhileAwaitingAcks(boolean sessionLock) throws Exception {
        write("await-" + UUID.randomUUID(), 1);
        CompletableFuture<SendResult<String, String>> ack = new CompletableFuture<>();
        OutboxPublisher publisher = publisher(record -> ack, sessionLock, new CopyOnWriteArrayList<>());
        try {
            publisher.wakeUp();
            Instant deadline = Instant.now().plusSeconds(10);
            long locks = 0;
            while (locks == 0 && Instant.now().isBefore(deadline)) {
                Thread.sleep(20);
                locks = advisoryLocks();
            }
            assertThat(locks).as("the lane is held while the ack is awaited").isPositive();
            Thread.sleep(100);
            Long open = jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    + "AND state LIKE 'idle in transaction%'", Long.class);
            ack.complete(null);
            Instant done = Instant.now().plusSeconds(10);
            while (unpublished() > 0 && Instant.now().isBefore(done)) {
                Thread.sleep(20);
            }
            assertThat(unpublished()).isZero();
            return open == null ? 0 : open;
        } finally {
            publisher.stop();
        }
    }

    private OutboxPublisher publisher(Function<ProducerRecord<String, String>, CompletableFuture<SendResult<String, String>>> reply,
                                      boolean sessionLock, List<Integer> sent) {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> record = inv.getArgument(0);
            sent.add(Integer.valueOf(record.value()));
            return reply.apply(record);
        });
        OutboxPublisher publisher = new OutboxPublisher(repository, kafka, tracing, transactionManager, 20, 1,
                Duration.ofSeconds(5), 4);
        return sessionLock ? publisher.withSessionLaneLock(dataSource) : publisher;
    }

    private static CompletableFuture<SendResult<String, String>> acked() {
        return CompletableFuture.completedFuture(null);
    }

    private void write(String key, int count) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            for (int seq = 0; seq < count; seq++) {
                repository.save(new OutboxEvent(UUID.randomUUID(), key, "Test", "t", String.valueOf(seq), Instant.now()));
            }
        });
    }

    /** The lane of a key with 4 lanes, as the outbox query computes it. */
    private int laneOf(String key) {
        Integer lane = jdbc.queryForObject("SELECT mod(hashtext(?)::bigint + 2147483648, 4)::int", Integer.class, key);
        return lane == null ? -1 : lane;
    }

    /** The backend holding this lane lock, polled for up to 10 s; null if none. */
    private Integer awaitLaneLockHolder(int lane) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            List<Integer> pids = jdbc.queryForList("SELECT pid FROM pg_locks WHERE locktype = 'advisory' "
                    + "AND classid = 7957555 AND objid::text::int = ? AND granted", Integer.class, lane);
            if (!pids.isEmpty()) {
                return pids.get(0);
            }
            Thread.sleep(20);
        }
        return null;
    }

    private long advisoryLocks() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 7957555",
                Long.class);
        return count == null ? 0 : count;
    }

    private long unpublished() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
        return count == null ? 0 : count;
    }
}
