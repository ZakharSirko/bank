package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.outbox.AccountEventPayload;

import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Reference data of the accounts of all shards (account_directory, a replica of account.events kept in every shard):
 * a step checks a beneficiary in another shard, and history events name a counterparty there, without reading the other
 * database. Eventually consistent (milliseconds behind): whatever is checked here is checked again by the step that
 * books on the account itself.
 */
@Component
public class AccountDirectory {

    public record Entry(UUID id, UUID ownerId, String iban, String name, CurrencyCode currency, AccountStatus status) {
    }

    private final JdbcTemplate jdbc;

    public AccountDirectory(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Reads the current shard's copy. */
    public Optional<Entry> find(UUID accountId) {
        List<Entry> found = jdbc.query("SELECT id, owner_id, iban, name, currency, status FROM account_directory WHERE id = ?",
                (rs, rowNum) -> new Entry(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getString(3),
                        rs.getString(4), CurrencyCode.valueOf(rs.getString(5)), AccountStatus.valueOf(rs.getString(6))),
                accountId);
        return found.stream().findFirst();
    }

    /**
     * Applies an account event to the current shard's copy. Idempotent and safe against an older event arriving after a
     * newer one (a redelivery): the row keeps the latest occurredAt.
     */
    public void apply(AccountEventPayload event) {
        jdbc.update("""
                INSERT INTO account_directory (id, owner_id, iban, name, currency, status, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET owner_id = excluded.owner_id, iban = excluded.iban, name = excluded.name,
                    currency = excluded.currency, status = excluded.status, updated_at = excluded.updated_at
                WHERE account_directory.updated_at <= excluded.updated_at
                """, event.id(), event.ownerId(), event.iban(), event.name(), event.currency().name(), event.status().name(),
                Timestamp.from(event.occurredAt()));
    }
}
