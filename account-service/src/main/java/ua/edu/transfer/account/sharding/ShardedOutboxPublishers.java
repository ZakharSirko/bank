package ua.edu.transfer.account.sharding;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.event.TransactionalEventListener;
import ua.edu.transfer.common.messaging.ProcessedMessageCleanup;
import ua.edu.transfer.common.outbox.OutboxEnqueued;
import ua.edu.transfer.common.outbox.OutboxPublisher;
import ua.edu.transfer.common.outbox.OutboxStore;
import ua.edu.transfer.common.outbox.OutboxTracing;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Sharding on: one outbox publisher per shard (each shard has its own outbox table, lanes and lane advisory locks), and
 * the per-shard maintenance that the common single-database beans would otherwise do (they are off with sharding):
 * purge of published outbox rows and of old processed_messages.
 * <p>
 * A commit wakes only the publisher of its own shard: the shard context is still set when the after-commit listener runs.
 */
public class ShardedOutboxPublishers {

    private static final Logger log = LoggerFactory.getLogger(ShardedOutboxPublishers.class);

    private final Shards shards;
    private final List<OutboxPublisher> publishers = new ArrayList<>();
    private final ProcessedMessageCleanup processedCleanup;

    public ShardedOutboxPublishers(Shards shards, OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                                   PlatformTransactionManager transactionManager, JdbcTemplate jdbc, Settings settings) {
        this(shards, store, kafka, tracing, transactionManager, jdbc, settings, List.of());
    }

    /** @param sessionLockShards each shard's own pool, for session lane locks (outbox.publisher.session-lane-lock); empty: off */
    public ShardedOutboxPublishers(Shards shards, OutboxStore store, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                                   PlatformTransactionManager transactionManager, JdbcTemplate jdbc, Settings settings,
                                   List<DataSource> sessionLockShards) {
        this.shards = shards;
        for (int shard = 0; shard < shards.count(); shard++) {
            PlatformTransactionManager bound = new ShardBoundTransactionManager(transactionManager, shard);
            OutboxPublisher publisher = new OutboxPublisher(store, kafka, tracing, bound, settings.batchSize(),
                    settings.maxBatchesPerRun(), settings.ackTimeout(), settings.lanes(), settings.retention(),
                    settings.busyRetry());
            if (!sessionLockShards.isEmpty()) {
                publisher.withSessionLaneLock(sessionLockShards.get(shard));
            }
            publishers.add(publisher);
        }
        this.processedCleanup = new ProcessedMessageCleanup(jdbc, settings.processedRetention(), settings.processedBatch(),
                Clock.systemUTC());
    }

    public record Settings(int batchSize, int maxBatchesPerRun, Duration ackTimeout, int lanes, Duration retention,
                           Duration busyRetry, Duration processedRetention, int processedBatch) {
    }

    @TransactionalEventListener
    public void onEnqueued(OutboxEnqueued event) {
        Integer shard = ShardContext.current();
        if (shard != null) {
            publishers.get(shard).onEnqueued(event);
        } else {
            publishers.forEach(publisher -> publisher.onEnqueued(event));
        }
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:500}")
    public void poll() {
        publishers.forEach(OutboxPublisher::wakeUp);
    }

    @Scheduled(cron = "${outbox.publisher.purge-cron:0 0 * * * *}")
    public void purgePublished() {
        for (int shard = 0; shard < publishers.size(); shard++) {
            OutboxPublisher publisher = publishers.get(shard);
            // the publisher purges in short transactions of its shard (its transaction manager is bound to it)
            eachShard(shard, "published outbox purge", publisher::purgePublished);
        }
    }

    @Scheduled(fixedDelayString = "${app.processed-messages.cleanup.interval:PT1H}", initialDelayString = "PT1M")
    public void purgeProcessedMessages() {
        shards.forEach(shard -> eachShard(shard, "processed_messages cleanup",
                () -> shards.run(shard, processedCleanup::purge)));
    }

    /** One shard's part of a periodic task: a shard that is down is skipped this time, the others still run. */
    private static void eachShard(int shard, String task, Runnable work) {
        try {
            work.run();
        } catch (RuntimeException exception) {
            log.warn("Shard {}: {} failed, will retry next time: {}", shard, task, exception.toString());
        }
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        for (OutboxPublisher publisher : publishers) {
            publisher.stop();
        }
    }
}
