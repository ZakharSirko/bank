package ua.edu.transfer.account.service;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.outbox.AccountEventPayload;
import ua.edu.transfer.account.sharding.ShardRoutingDataSource;
import ua.edu.transfer.account.sharding.ShardUnavailableException;
import ua.edu.transfer.account.sharding.Shards;

import java.sql.Timestamp;
import java.time.Instant;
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

    private record Loaded(Entry entry, Instant updatedAt) {
    }

    /** A read of another shard while a transaction of this one is open: kept short. */
    private static final int HOME_READ_TIMEOUT_SECONDS = 2;
    private static final RowMapper<Entry> ENTRY = (rs, rowNum) -> new Entry(rs.getObject(1, UUID.class),
            rs.getObject(2, UUID.class), rs.getString(3), rs.getString(4), CurrencyCode.valueOf(rs.getString(5)),
            AccountStatus.valueOf(rs.getString(6)));

    private final JdbcTemplate jdbc;
    private final Shards shards;
    /** The shards' own pools (sharding on), for reading an account in its home shard outside the current transaction. */
    private final List<JdbcTemplate> homeShards;

    public AccountDirectory(JdbcTemplate jdbc, Shards shards, ObjectProvider<ShardRoutingDataSource> routing) {
        this.jdbc = jdbc;
        this.shards = shards;
        ShardRoutingDataSource dataSource = routing.getIfAvailable();
        this.homeShards = dataSource == null ? List.of() : dataSource.shards().stream().map(pool -> {
            JdbcTemplate template = new JdbcTemplate(pool);
            template.setQueryTimeout(HOME_READ_TIMEOUT_SECONDS);
            return template;
        }).toList();
    }

    /** Reads the current shard's copy. */
    public Optional<Entry> find(UUID accountId) {
        return jdbc.query("SELECT id, owner_id, iban, name, currency, status FROM account_directory WHERE id = ?", ENTRY,
                accountId).stream().findFirst();
    }

    /**
     * The current shard's copy, or, when it has none yet (an account opened a moment ago, its event not applied here
     * yet), the account itself read from its home shard; that read is then also kept in this shard's copy. A home shard
     * that is unreachable gives {@link ShardUnavailableException} (retry), not "no such account".
     */
    public Optional<Entry> findOrReadHome(UUID accountId) {
        Optional<Entry> local = find(accountId);
        if (local.isPresent() || homeShards.isEmpty()) {
            return local;
        }
        int home = shards.of(accountId);
        Optional<Loaded> loaded;
        try {
            loaded = homeShards.get(home).query(
                    "SELECT id, owner_id, iban, name, currency, status, updated_at FROM accounts WHERE id = ?",
                    (rs, rowNum) -> new Loaded(ENTRY.mapRow(rs, rowNum), rs.getTimestamp(7).toInstant()), accountId)
                    .stream().findFirst();
        } catch (DataAccessException unreachable) {
            throw new ShardUnavailableException(home);
        }
        loaded.ifPresent(found -> upsert(found.entry(), found.updatedAt()));
        return loaded.map(Loaded::entry);
    }

    /**
     * Applies an account event to the current shard's copy. Idempotent and safe against an older event arriving after a
     * newer one (a redelivery): the row keeps the latest occurredAt.
     */
    public void apply(AccountEventPayload event) {
        upsert(new Entry(event.id(), event.ownerId(), event.iban(), event.name(), event.currency(), event.status()),
                event.occurredAt());
    }

    private void upsert(Entry entry, Instant updatedAt) {
        jdbc.update("""
                INSERT INTO account_directory (id, owner_id, iban, name, currency, status, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET owner_id = excluded.owner_id, iban = excluded.iban, name = excluded.name,
                    currency = excluded.currency, status = excluded.status, updated_at = excluded.updated_at
                WHERE account_directory.updated_at <= excluded.updated_at
                """, entry.id(), entry.ownerId(), entry.iban(), entry.name(), entry.currency().name(), entry.status().name(),
                Timestamp.from(updatedAt));
    }
}
