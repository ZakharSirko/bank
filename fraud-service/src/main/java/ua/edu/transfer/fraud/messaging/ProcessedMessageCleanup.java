package ua.edu.transfer.fraud.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * TTL-очищення processed_messages: без нього таблиця ідемпотентності росте з кожним повідомленням.
 * <p>
 * Запис потрібен, лише поки дублікат ще може прийти. Повтори оркестратора приходять за хвилини
 * (step-timeout × max-attempts з паузами), але повторне читання топіка (скидання офсетів групи) може
 * повернути повідомлення за весь час зберігання в Kafka - звідси типове вікно 7 днів, як retention топіків.
 * Видалення порціями (batch-size), щоб не тримати довгу транзакцію й блокування на великій таблиці.
 * Індекс за processed_at - у міграції.
 */
@Component
@ConditionalOnProperty(name = "app.processed-messages.cleanup.enabled", havingValue = "true", matchIfMissing = true)
public class ProcessedMessageCleanup {

    private static final Logger log = LoggerFactory.getLogger(ProcessedMessageCleanup.class);

    private final JdbcTemplate jdbc;
    private final Duration retention;
    private final int batchSize;
    private final Clock clock;

    @Autowired
    public ProcessedMessageCleanup(JdbcTemplate jdbc,
                                   @Value("${app.processed-messages.retention:7d}") Duration retention,
                                   @Value("${app.processed-messages.cleanup.batch-size:5000}") int batchSize) {
        this(jdbc, retention, batchSize, Clock.systemUTC());
    }

    ProcessedMessageCleanup(JdbcTemplate jdbc, Duration retention, int batchSize, Clock clock) {
        this.jdbc = jdbc;
        this.retention = retention;
        this.batchSize = batchSize;
        this.clock = clock;
    }

    /** @return скільки записів видалено */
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
