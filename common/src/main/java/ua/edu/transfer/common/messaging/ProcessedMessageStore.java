package ua.edu.transfer.common.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Idempotent consumer. The insert runs in the same transaction as the state change it guards (JpaTransactionManager
 * hands JdbcTemplate the same connection), so both commit or neither does. The primary key (consumer, message_id) is
 * the guarantee, not a "seen before?" read: a concurrent duplicate blocks on the first one's commit and then conflicts.
 */
@Component
public class ProcessedMessageStore {

    private final JdbcTemplate jdbc;
    /** null without a registry (unit tests) */
    private final MeterRegistry registry;
    /** bank.messages.duplicates{consumer}: duplicates are counted here and logged at DEBUG by the consumers */
    private final Map<String, Counter> duplicates = new ConcurrentHashMap<>();

    public ProcessedMessageStore(JdbcTemplate jdbc) {
        this(jdbc, (MeterRegistry) null);
    }

    @Autowired
    public ProcessedMessageStore(JdbcTemplate jdbc, ObjectProvider<MeterRegistry> registry) {
        this(jdbc, registry.getIfAvailable());
    }

    ProcessedMessageStore(JdbcTemplate jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.registry = registry;
    }

    /** @return true if the message is new and must be processed, false for a duplicate */
    public boolean markProcessed(String consumer, UUID messageId) {
        boolean fresh = jdbc.update("""
                INSERT INTO processed_messages (consumer, message_id, processed_at)
                VALUES (?, ?, now())
                ON CONFLICT (consumer, message_id) DO NOTHING
                """, consumer, messageId) == 1;
        if (!fresh && registry != null) {
            duplicates.computeIfAbsent(consumer, name -> Counter.builder("bank.messages.duplicates")
                    .description("Messages skipped as already processed (redelivery, retries)")
                    .tag("consumer", name).register(registry)).increment();
        }
        return fresh;
    }

    /** Whether the message was already processed (a read; the guarantee is still {@link #markProcessed}). */
    public boolean isProcessed(String consumer, UUID messageId) {
        Boolean found = jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM processed_messages WHERE consumer = ? AND message_id = ?)",
                Boolean.class, consumer, messageId);
        return Boolean.TRUE.equals(found);
    }
}
