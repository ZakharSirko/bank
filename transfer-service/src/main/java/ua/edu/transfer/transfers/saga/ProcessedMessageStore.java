package ua.edu.transfer.transfers.saga;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Idempotent consumer. Запис виконується в тій самій транзакції, що й зміна стану переказу
 * (JpaTransactionManager віддає JdbcTemplate те саме з'єднання): або обидва зафіксовані, або жоден.
 * Гарантію дає первинний ключ (consumer, message_id), а не перевірка "чи вже бачили".
 */
@Component
public class ProcessedMessageStore {

    private final JdbcTemplate jdbc;

    public ProcessedMessageStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true, якщо повідомлення нове (його треба обробити); false, якщо це дублікат. */
    public boolean markProcessed(String consumer, UUID messageId) {
        return jdbc.update("""
                INSERT INTO processed_messages (consumer, message_id, processed_at)
                VALUES (?, ?, now())
                ON CONFLICT (consumer, message_id) DO NOTHING
                """, consumer, messageId) == 1;
    }
}
