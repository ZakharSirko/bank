package ua.edu.transfer.common.messaging;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Idempotent consumer. The insert runs in the same transaction as the state change it guards (JpaTransactionManager
 * hands JdbcTemplate the same connection), so both commit or neither does. The primary key (consumer, message_id) is
 * the guarantee, not a "seen before?" read: a concurrent duplicate blocks on the first one's commit and then conflicts.
 */
@Component
public class ProcessedMessageStore {

    private final JdbcTemplate jdbc;

    public ProcessedMessageStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true if the message is new and must be processed, false for a duplicate */
    public boolean markProcessed(String consumer, UUID messageId) {
        return jdbc.update("""
                INSERT INTO processed_messages (consumer, message_id, processed_at)
                VALUES (?, ?, now())
                ON CONFLICT (consumer, message_id) DO NOTHING
                """, consumer, messageId) == 1;
    }

    /** Whether the message was already processed (a read; the guarantee is still {@link #markProcessed}). */
    public boolean isProcessed(String consumer, UUID messageId) {
        Boolean found = jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM processed_messages WHERE consumer = ? AND message_id = ?)",
                Boolean.class, consumer, messageId);
        return Boolean.TRUE.equals(found);
    }
}
