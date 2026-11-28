package ua.edu.transfer.common.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * TTL cleanup of processed_messages, which otherwise grows with every message.
 * <p>
 * A row is needed only while a duplicate can still arrive. Orchestrator retries come within minutes, but re-reading a
 * topic (a consumer-group offset reset) can redeliver anything Kafka still retains, hence the 8-day default: topic
 * retention (7 days) plus a day. Deletes in chunks so no long transaction holds locks on a big table; processed_at is indexed.
 */
@Component
// a sharded service (app.sharding.enabled) cleans every shard database itself
@ConditionalOnExpression("${app.processed-messages.cleanup.enabled:true} and !${app.sharding.enabled:false}")
public class ProcessedMessageCleanup {

    private static final Logger log = LoggerFactory.getLogger(ProcessedMessageCleanup.class);

    private final JdbcTemplate jdbc;
    private final Duration retention;
    private final int batchSize;
    private final Clock clock;

    @Autowired
    public ProcessedMessageCleanup(JdbcTemplate jdbc,
                                   @Value("${app.processed-messages.retention:8d}") Duration retention,
                                   @Value("${app.processed-messages.cleanup.batch-size:5000}") int batchSize) {
        this(jdbc, retention, batchSize, Clock.systemUTC());
    }

    public ProcessedMessageCleanup(JdbcTemplate jdbc, Duration retention, int batchSize, Clock clock) {
        this.jdbc = jdbc;
        this.retention = retention;
        this.batchSize = batchSize;
        this.clock = clock;
    }

    /** @return number of deleted rows */
    @Scheduled(fixedDelayString = "${app.processed-messages.cleanup.interval:PT1H}", initialDelayString = "PT1M")
    public int purge() {
        Timestamp cutoff = Timestamp.from(Instant.now(clock).minus(retention));
        int total = 0;
        int deleted;
        do {
            deleted = jdbc.update("""
                    DELETE FROM processed_messages WHERE ctid IN (
                        SELECT ctid FROM processed_messages WHERE processed_at < ? LIMIT ?)
                    """, cutoff, batchSize);
            total += deleted;
        } while (deleted == batchSize);
        if (total > 0) {
            log.info("Purged {} processed messages older than {}", total, retention);
        }
        return total;
    }
}
