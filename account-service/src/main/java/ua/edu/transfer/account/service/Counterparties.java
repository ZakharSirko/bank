package ua.edu.transfer.account.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.saga.TransactionBookedEvent;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Name and IBAN of a booking's counterparty for the history event: the account in this shard, else the account
 * directory's copy (an account in another shard).
 * <p>
 * app.saga.batch.counterparty-prefetch=true: a batch transaction reads the counterparties of all its records with one
 * query up front ({@link #prefetch}); a booking takes its counterparty from there. One that was not found then (or not
 * prefetched) is looked up as before, so a directory row that arrives during the batch is still seen.
 */
@Component
public class Counterparties {

    private final AccountRepository accounts;
    private final AccountDirectory directory;
    private final JdbcTemplate jdbc;
    private final boolean prefetch;

    public Counterparties(AccountRepository accounts, AccountDirectory directory, JdbcTemplate jdbc,
                          @Value("${app.saga.batch.counterparty-prefetch:false}") boolean prefetch) {
        this.accounts = accounts;
        this.directory = directory;
        this.jdbc = jdbc;
        this.prefetch = prefetch;
    }

    /** One query for these accounts (own rows first, the directory for the others), kept for the current transaction. */
    public void prefetch(Collection<UUID> accountIds) {
        if (!prefetch || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        Set<UUID> ids = new LinkedHashSet<>(accountIds);
        ids.remove(null);
        Prefetched prefetched = prefetched();
        if (prefetched != null) {
            ids.removeAll(prefetched.found.keySet());
        }
        if (ids.isEmpty()) {
            return;
        }
        Map<UUID, TransactionBookedEvent.Counterparty> found = new HashMap<>();
        // the directory row is joined only when the account is not in this shard (the order of the old lookup)
        jdbc.query("""
                SELECT ids.id, COALESCE(a.name, d.name), COALESCE(a.iban, d.iban)
                FROM unnest(?::uuid[]) AS ids(id)
                LEFT JOIN accounts a ON a.id = ids.id
                LEFT JOIN account_directory d ON d.id = ids.id AND a.id IS NULL
                WHERE a.id IS NOT NULL OR d.id IS NOT NULL
                """, statement -> statement.setArray(1, statement.getConnection().createArrayOf("uuid", ids.toArray())),
                row -> {
                    found.put(row.getObject(1, UUID.class),
                            new TransactionBookedEvent.Counterparty(row.getString(2), row.getString(3), null));
                });
        if (prefetched == null) {
            prefetched = new Prefetched(this);
            TransactionSynchronizationManager.registerSynchronization(prefetched);
        }
        prefetched.found.putAll(found);
    }

    /** The counterparty, or null when the account is known neither here nor in the directory. */
    public TransactionBookedEvent.Counterparty of(UUID accountId) {
        Prefetched prefetched = prefetched();
        TransactionBookedEvent.Counterparty known = prefetched == null ? null : prefetched.found.get(accountId);
        if (known != null) {
            return known;
        }
        return accounts.findById(accountId)
                .map(account -> new TransactionBookedEvent.Counterparty(account.getName(), account.getIban(), null))
                .or(() -> directory.find(accountId)
                        .map(entry -> new TransactionBookedEvent.Counterparty(entry.name(), entry.iban(), null)))
                .orElse(null);
    }

    private Prefetched prefetched() {
        if (!prefetch || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return null;
        }
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof Prefetched own && own.owner == this) {
                return own;
            }
        }
        return null;
    }

    /** The prefetched counterparties of one transaction; it goes with the transaction's synchronizations. */
    private static final class Prefetched implements TransactionSynchronization {
        final Object owner;
        final Map<UUID, TransactionBookedEvent.Counterparty> found = new HashMap<>();

        Prefetched(Object owner) {
            this.owner = Objects.requireNonNull(owner);
        }
    }
}
