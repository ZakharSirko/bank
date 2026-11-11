package ua.edu.transfer.common.outbox;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Transactional outbox publisher, at-least-once: if the send succeeds but the DB commit does not, the message goes out
 * again, and consumers deduplicate by eventId / commandId.
 * <ul>
 *   <li><b>When:</b> right after the commit that wrote a message ({@link OutboxEnqueued}, or after its delay), plus a
 *       timer as the fallback for messages of other instances and missed wake-ups.</li>
 *   <li><b>How:</b> a batch is sent asynchronously (the producer coalesces records into shared requests) and then all
 *       acks are awaited; a full batch is followed by the next one immediately.</li>
 *   <li><b>Ordering:</b> messages are split into lanes by hash(key) mod lanes (PostgreSQL hashtext). Lanes publish in
 *       parallel, each by one thread per instance and under its own cross-instance advisory lock. All messages of a key
 *       share a lane, so they reach Kafka in id order, and the idempotent producer keeps that order in the partition.
 *       Only the contiguous acknowledged prefix is marked published; after the first failure the publisher waits until
 *       every send of the batch has finished, then the rest is sent again (a duplicate, never a reordering).</li>
 *   <li><b>Changing the lane count</b> (outbox.publisher.lanes, OUTBOX_LANES) is safe for rows already pending when
 *       every publisher uses the same new value: all pending rows of a key move to the same new lane together and are
 *       still published there in id order. It is not safe while instances with different values run at once (a rolling
 *       restart): one key can then sit in two lanes under two different locks and two instances may publish its rows
 *       concurrently, out of order. So: stop every replica of the service (or let its outbox drain), change the value
 *       everywhere, start them again. More lanes raise the publishing parallelism per database (each lane is one
 *       thread per instance holding its lane lock); the per-key order does not depend on the count.</li>
 *   <li><b>Session lane lock</b> (outbox.publisher.session-lane-lock, {@link #withSessionLaneLock}): the lane is held by
 *       a session-level advisory lock on a connection of its own (autocommit) instead of the batch transaction's lock, so
 *       no transaction stays open while acks are awaited: the batch is read in one short transaction, sent and awaited
 *       outside any, and its acknowledged prefix marked in another short one before the lane is unlocked. Same lock key
 *       as the transaction-scoped lock, so instances in either mode exclude each other. An instance that dies ends its
 *       session, which releases the lane.</li>
 * </ul>
 */
@Component
// a sharded service (app.sharding.enabled) runs one publisher per shard database itself
@ConditionalOnExpression("${outbox.publisher.enabled:true} and !${app.sharding.enabled:false}")
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxStore store;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxTracing tracing;
    private final TransactionTemplate tx;
    private final int batchSize;
    private final int maxBatchesPerRun;
    private final Duration ackTimeout;
    /** First delay before looking at a lane again that another instance was publishing; doubles while it stays busy. */
    private final Duration busyRetry;
    private final Duration retention;
    /** Rows per purge statement: the hourly purge runs as short transactions instead of one long DELETE. */
    private final int purgeBatch;
    private final List<Lane> lanes = new ArrayList<>();
    /** Session lane locks are taken on connections of this pool; null: the batch transaction holds the lane. */
    private volatile DataSource laneLockSource;
    /** Key space of the lane lock, shared with the transaction-scoped pg_try_advisory_xact_lock(7957555, lane). */
    static final int LANE_LOCK_SPACE = 7957555;
    private static final int LANE_BUSY = -1;
    private static final int MAX_BUSY_DOUBLINGS = 5;
    /** Delayed wake-ups for messages that only become publishable after not_before. */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "outbox-publisher-timer");
        thread.setDaemon(true);
        return thread;
    });

    /** A publishing lane: its own thread and its own "a pass is already scheduled" flag. */
    private static final class Lane {
        final int id;
        final ExecutorService worker;
        final AtomicBoolean scheduled = new AtomicBoolean();
        /** Passes in a row that found the lane held by another instance (lane worker thread only). */
        int busyPasses;

        Lane(int id) {
            this.id = id;
            this.worker = Executors.newSingleThreadExecutor(task -> {
                Thread thread = new Thread(task, "outbox-publisher-" + id);
                thread.setDaemon(true);
                return thread;
            });
        }
    }

    @Autowired
    public OutboxPublisher(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager,
                           @Value("${outbox.publisher.batch-size:100}") int batchSize,
                           @Value("${outbox.publisher.max-batches-per-run:50}") int maxBatchesPerRun,
                           @Value("${outbox.publisher.ack-timeout:10s}") Duration ackTimeout,
                           @Value("${outbox.publisher.lanes:4}") int lanes,
                           @Value("${outbox.publisher.retention:7d}") Duration retention,
                           @Value("${outbox.publisher.busy-retry:20ms}") Duration busyRetry,
                           @Value("${outbox.publisher.purge-batch-size:10000}") int purgeBatch,
                           @Value("${outbox.publisher.session-lane-lock:false}") boolean sessionLaneLock,
                           ObjectProvider<DataSource> dataSource) {
        this(store, kafka, tracing, transactionManager, batchSize, maxBatchesPerRun, ackTimeout, lanes, retention,
                busyRetry, purgeBatch);
        if (sessionLaneLock) {
            withSessionLaneLock(dataSource.getObject());
        }
    }

    public OutboxPublisher(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager, int batchSize, int maxBatchesPerRun,
                           Duration ackTimeout, int lanes, Duration retention, Duration busyRetry, int purgeBatch) {
        this.store = store;
        this.kafka = kafka;
        this.tracing = tracing;
        this.tx = new TransactionTemplate(transactionManager);
        this.batchSize = batchSize;
        this.maxBatchesPerRun = maxBatchesPerRun;
        this.ackTimeout = ackTimeout;
        this.retention = retention;
        this.busyRetry = busyRetry;
        this.purgeBatch = Math.max(1, purgeBatch);
        for (int lane = 0; lane < Math.max(1, lanes); lane++) {
            this.lanes.add(new Lane(lane));
        }
    }

    public OutboxPublisher(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager, int batchSize, int maxBatchesPerRun,
                           Duration ackTimeout, int lanes, Duration retention, Duration busyRetry) {
        this(store, kafka, tracing, transactionManager, batchSize, maxBatchesPerRun, ackTimeout, lanes, retention,
                busyRetry, 10_000);
    }

    public OutboxPublisher(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager, int batchSize, int maxBatchesPerRun,
                           Duration ackTimeout, int lanes, Duration retention) {
        this(store, kafka, tracing, transactionManager, batchSize, maxBatchesPerRun, ackTimeout, lanes, retention,
                Duration.ofMillis(20));
    }

    public OutboxPublisher(OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager, int batchSize, int maxBatchesPerRun,
                           Duration ackTimeout, int lanes) {
        this(store, kafka, tracing, transactionManager, batchSize, maxBatchesPerRun, ackTimeout, lanes, Duration.ofDays(7));
    }

    /** Lanes are held by session advisory locks on connections of this pool (no transaction while acks are awaited). */
    public OutboxPublisher withSessionLaneLock(DataSource dataSource) {
        this.laneLockSource = dataSource;
        return this;
    }

    /** Wakes every lane; wake-ups that arrive while a pass is pending collapse into that pass. */
    public void wakeUp() {
        lanes.forEach(this::wake);
    }

    private void wake(Lane lane) {
        if (lane.scheduled.compareAndSet(false, true)) {
            try {
                lane.worker.execute(() -> drain(lane.id));
            } catch (RejectedExecutionException exception) {
                lane.scheduled.set(false); // shutting down
            }
        }
    }

    @TransactionalEventListener
    public void onEnqueued(OutboxEnqueued event) {
        if (event.delay().isZero()) {
            wakeUp();
        } else {
            try {
                timer.schedule(this::wakeUp, event.delay().toMillis(), TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException exception) {
                // shutting down
            }
        }
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:500}")
    public void poll() {
        wakeUp();
    }

    /** Publishes a lane while batches come back full (at most maxBatchesPerRun in a row, then a fresh pass). */
    void drain(int laneId) {
        Lane lane = lanes.get(laneId);
        lane.scheduled.set(false); // messages committed during this pass trigger the next one
        try {
            for (int batchNumber = 0; batchNumber < maxBatchesPerRun; batchNumber++) {
                int published = tryPublishBatch(laneId);
                if (published == LANE_BUSY) {
                    retryWhileBusy(lane);
                    return;
                }
                lane.busyPasses = 0;
                if (published < batchSize) {
                    return;
                }
            }
            wake(lane);
        } catch (RuntimeException exception) {
            log.warn("Outbox publishing (lane {}) failed, will retry: {}", laneId, exception.toString());
        }
    }

    /**
     * Another instance is publishing the lane and may have read it before this instance's commit: with several
     * instances that wake-up would otherwise wait for the poll. Looks again shortly, backing off while the lane stays
     * busy (e.g. the other instance waits for Kafka acks): 20, 40, ... 640 ms by default.
     */
    private void retryWhileBusy(Lane lane) {
        long delay = busyRetry.toMillis() << Math.min(lane.busyPasses, MAX_BUSY_DOUBLINGS);
        lane.busyPasses++;
        try {
            timer.schedule(() -> wake(lane), delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException exception) {
            // shutting down
        }
    }

    /** One batch of a lane in one transaction; returns how many were published (0: nothing, or another instance has the lane). */
    int publishBatch(int lane) {
        return Math.max(0, tryPublishBatch(lane));
    }

    /** Like {@link #publishBatch}, but {@link #LANE_BUSY} when another instance holds the lane. */
    private int tryPublishBatch(int lane) {
        DataSource lockSource = laneLockSource;
        if (lockSource != null) {
            return tryPublishBatchUnderSessionLock(lockSource, lane);
        }
        Integer published = tx.execute(status -> {
            if (!store.tryPublisherLock(lane)) {
                return LANE_BUSY;
            }
            List<? extends OutboxMessage> batch = store.lockNextBatch(batchSize, lanes.size(), lane);
            List<CompletableFuture<SendResult<String, String>>> acks = new ArrayList<>(batch.size());
            for (OutboxMessage message : batch) {
                acks.add(send(message));
            }
            return markAcknowledgedPrefix(batch, acks);
        });
        return published == null ? 0 : published;
    }

    /**
     * The lane under a session advisory lock: read the batch (short transaction), send and await the acks (no
     * transaction), mark the acknowledged prefix (short transaction), unlock. The lock connection goes back to the pool
     * only once the lock is released; if that cannot be confirmed, the connection is aborted (its session ends, which
     * releases the lock).
     */
    private int tryPublishBatchUnderSessionLock(DataSource lockSource, int lane) {
        Connection connection;
        try {
            connection = lockSource.getConnection();
        } catch (SQLException exception) {
            throw new IllegalStateException("No connection for the outbox lane lock", exception);
        }
        boolean released = false;
        try {
            connection.setAutoCommit(true);
            if (!advisory(connection, "SELECT pg_try_advisory_lock(?, ?)", lane)) {
                released = true; // nothing taken
                return LANE_BUSY;
            }
            try {
                List<? extends OutboxMessage> batch = tx.execute(status -> store.lockNextBatch(batchSize, lanes.size(), lane));
                if (batch == null || batch.isEmpty()) {
                    return 0;
                }
                List<CompletableFuture<SendResult<String, String>>> acks = new ArrayList<>(batch.size());
                for (OutboxMessage message : batch) {
                    acks.add(send(message));
                }
                int acknowledged = awaitAcknowledgedPrefix(batch, acks);
                if (acknowledged > 0) {
                    List<Long> ids = idsOfPrefix(batch, acknowledged);
                    tx.executeWithoutResult(status -> store.markPublished(ids, Instant.now()));
                }
                return acknowledged;
            } finally {
                released = advisory(connection, "SELECT pg_advisory_unlock(?, ?)", lane);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Outbox lane lock " + lane + " failed", exception);
        } finally {
            closeLockConnection(connection, released, lane);
        }
    }

    private static boolean advisory(Connection connection, String sql, int lane) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, LANE_LOCK_SPACE);
            statement.setInt(2, lane);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    /** Back to the pool when the lock is released; otherwise the session is ended (abort), and the lock with it. */
    private static void closeLockConnection(Connection connection, boolean released, int lane) {
        if (!released) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SELECT pg_advisory_unlock_all()");
                released = true;
            } catch (SQLException exception) {
                log.warn("Outbox lane {}: lock not confirmed released, ending its session: {}", lane, exception.toString());
            }
        }
        try {
            if (!released) {
                connection.abort(Runnable::run);
            }
            connection.close();
        } catch (SQLException exception) {
            log.warn("Outbox lane {}: closing the lock connection failed: {}", lane, exception.toString());
        }
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxMessage message) {
        ProducerRecord<String, String> record = new ProducerRecord<>(message.getTopic(), message.getKey(), message.getPayload());
        record.headers().add("eventId", message.getEventId().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("eventType", message.getEventType().getBytes(StandardCharsets.UTF_8));
        try {
            return tracing.inTrace(message.getTraceparent(), message.getEventType(), () -> kafka.send(record));
        } catch (RuntimeException exception) { // the producer refused the record (e.g. no metadata within max.block.ms)
            return CompletableFuture.failedFuture(exception);
        }
    }

    /**
     * Marks messages published up to the first unacknowledged one and returns their number: one UPDATE by id for the
     * whole prefix (the entities stay unchanged, so the flush adds no per-row updates).
     */
    private int markAcknowledgedPrefix(List<? extends OutboxMessage> batch,
                                       List<CompletableFuture<SendResult<String, String>>> acks) {
        int acknowledged = awaitAcknowledgedPrefix(batch, acks);
        if (acknowledged > 0) {
            store.markPublished(idsOfPrefix(batch, acknowledged), Instant.now());
        }
        return acknowledged;
    }

    private static List<Long> idsOfPrefix(List<? extends OutboxMessage> batch, int count) {
        List<Long> ids = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            ids.add(batch.get(index).getId());
        }
        return ids;
    }

    /** Waits for the acks in order; the length of the acknowledged prefix (after a failure, every send has finished). */
    private int awaitAcknowledgedPrefix(List<? extends OutboxMessage> batch,
                                        List<CompletableFuture<SendResult<String, String>>> acks) {
        long deadline = System.nanoTime() + ackTimeout.toNanos();
        int acknowledged = 0;
        try {
            for (; acknowledged < batch.size(); acknowledged++) {
                acks.get(acknowledged).get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException exception) {
            log.warn("Outbox event {} not published, will retry: {}", batch.get(acknowledged).getEventId(), exception.toString());
        }
        if (acknowledged < batch.size()) {
            settleRest(acks, acknowledged);
        }
        return acknowledged;
    }

    /**
     * After a failed or unacknowledged send the rest of the batch is sent again by the next pass; before that, every
     * send of this batch must have finished, or a later message of the same key still in flight could reach its
     * partition after the retried earlier one. The idempotent producer fails the later in-flight batches of a partition
     * whose earlier batch failed, so once all have finished nothing of the key is ahead of the retry. Bounded by the
     * producer's delivery timeout (each send completes, successfully or not, within it).
     */
    private void settleRest(List<CompletableFuture<SendResult<String, String>>> acks, int from) {
        CompletableFuture<?>[] rest = acks.subList(from, acks.size()).toArray(CompletableFuture[]::new);
        try {
            CompletableFuture.allOf(rest).get(SETTLE_REST_MAX.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException exception) {
            // a later send failed too: all have finished, which is what is waited for
        } catch (TimeoutException exception) {
            log.warn("Outbox: {} sends still pending after {}; the retry may overtake them", rest.length, SETTLE_REST_MAX);
        }
    }

    /** Longer than the producer's delivery.timeout.ms (120 s by default), after which every send has completed. */
    private static final Duration SETTLE_REST_MAX = Duration.ofMinutes(3);

    /** Deletes published messages older than the retention, purgeBatch rows per statement, each in its own transaction. */
    @Scheduled(cron = "${outbox.publisher.purge-cron:0 0 * * * *}")
    public int purgePublished() {
        Instant cutoff = Instant.now().minus(retention);
        int total = 0;
        int deleted;
        do {
            Integer chunk = tx.execute(status -> store.deletePublishedBefore(cutoff, purgeBatch));
            deleted = chunk == null ? 0 : chunk;
            total += deleted;
        } while (deleted == purgeBatch);
        if (total > 0) {
            log.info("Purged {} published outbox events", total);
        }
        return total;
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        timer.shutdownNow();
        for (Lane lane : lanes) {
            lane.worker.shutdown();
        }
        for (Lane lane : lanes) {
            lane.worker.awaitTermination(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
