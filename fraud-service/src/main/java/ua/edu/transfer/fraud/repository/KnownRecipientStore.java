package ua.edu.transfer.fraud.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

/** Recipients the initiator has already transferred to successfully. Writes are idempotent (ON CONFLICT DO NOTHING). */
@Component
public class KnownRecipientStore {

    private final JdbcTemplate jdbc;

    public KnownRecipientStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public boolean isKnown(UUID initiatorKey, UUID destination) {
        Boolean known = jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM known_recipients WHERE initiator_key = ? AND destination_account_id = ?)
                """, Boolean.class, initiatorKey, destination);
        return Boolean.TRUE.equals(known);
    }

    /** @return true when the recipient appears for the first time */
    public boolean remember(UUID initiatorKey, UUID destination, Instant completedAt) {
        return jdbc.update("""
                INSERT INTO known_recipients (initiator_key, destination_account_id, first_completed_at)
                VALUES (?, ?, ?)
                ON CONFLICT (initiator_key, destination_account_id) DO NOTHING
                """, initiatorKey, destination, Timestamp.from(completedAt)) == 1;
    }
}
