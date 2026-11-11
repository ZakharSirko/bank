package ua.edu.transfer.account.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ua.edu.transfer.account.config.RedisCacheConfig;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.saga.TransactionBookedEvent;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Ledger booking + transaction.events event (via the outbox) in the same transaction as the balance change, plus cache
 * eviction. Shared by the transfer saga and deposits.
 * <p>
 * app.cache.batched-evictions=true: the accounts evicted in a transaction are evicted after its commit with one Redis
 * DEL instead of one per booking; same rules otherwise (after the commit only, nothing on a rollback, a Redis failure is
 * logged).
 */
@Component
public class LedgerBooking {

    public static final String ACCOUNTS_CACHE = "accounts";

    private final LedgerEntryRepository ledger;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final CacheManager cacheManager;
    private final Counterparties counterparties;
    private final boolean batchedEvictions;

    public LedgerBooking(LedgerEntryRepository ledger, OutboxService outbox, TopicProperties topics,
                         CacheManager cacheManager, Counterparties counterparties,
                         @Value("${app.cache.batched-evictions:false}") boolean batchedEvictions) {
        this.ledger = ledger;
        this.outbox = outbox;
        this.topics = topics;
        this.cacheManager = cacheManager;
        this.counterparties = counterparties;
        this.batchedEvictions = batchedEvictions;
    }

    /**
     * @param reference             transfer or deposit id (transfer_id of the booking)
     * @param counterpartyAccountId counterpart account in this bank, or null (deposits)
     * @param category              history category: TRANSFER, DEPOSIT
     */
    public LedgerEntry book(Account account, UUID reference, LedgerEntry.Direction direction, BigDecimal amount,
                            UUID counterpartyAccountId, String category) {
        return publish(account, ledger.save(new LedgerEntry(account, reference, direction, amount, Instant.now())),
                counterpartyAccountId, category);
    }

    /**
     * Deferred credit (app.credits.mode=DEFERRED): a CREDIT booking without a balance change and the same history event;
     * CreditFolder folds it into the balance.
     */
    public LedgerEntry bookPendingCredit(Account account, UUID reference, BigDecimal amount, UUID counterpartyAccountId,
                                         String category) {
        return publish(account, ledger.save(LedgerEntry.pendingCredit(account, reference, amount, Instant.now())),
                counterpartyAccountId, category);
    }

    private LedgerEntry publish(Account account, LedgerEntry entry, UUID counterpartyAccountId, String category) {
        UUID reference = entry.getTransferId();
        LedgerEntry.Direction direction = entry.getDirection();
        BigDecimal amount = entry.getAmount();
        evict(account.getId());

        // a counterparty in another shard: from the account directory
        TransactionBookedEvent.Counterparty counterparty = counterpartyAccountId == null ? null
                : counterparties.of(counterpartyAccountId);
        UUID eventId = UUID.nameUUIDFromBytes(("booking:" + reference + ":" + account.getId() + ":" + direction)
                .getBytes(StandardCharsets.UTF_8));
        TransactionBookedEvent event = new TransactionBookedEvent(eventId, reference, account.getId(), account.getOwnerId(),
                direction.name(),
                new TransactionBookedEvent.Money(amount, account.getCurrency().name()), counterparty,
                category, List.of(), entry.getBookedAt());
        // key = account: one account's events stay ordered within a partition
        outbox.enqueue(eventId, "Account", account.getId().toString(), "TransactionBooked",
                topics.transactionEvents(), event);
        return entry;
    }

    /**
     * Evicts the account from the cache. TransactionAwareCacheManagerProxy defers this to the commit (otherwise another
     * request could cache the old balance again), and ResilientCacheManager keeps a Redis failure from breaking the step.
     */
    public void evict(UUID accountId) {
        if (batchedEvictions && cacheManager instanceof RedisCacheConfig.AccountCacheManager accountCache
                && TransactionSynchronizationManager.isSynchronizationActive()) {
            pendingEvictions(accountCache).accountIds.add(accountId);
            return;
        }
        Cache cache = cacheManager.getCache(ACCOUNTS_CACHE);
        if (cache != null) {
            cache.evict(accountId);
        }
    }

    private PendingEvictions pendingEvictions(RedisCacheConfig.AccountCacheManager accountCache) {
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof PendingEvictions pending && pending.owner == this) {
                return pending;
            }
        }
        PendingEvictions pending = new PendingEvictions(this, accountCache);
        TransactionSynchronizationManager.registerSynchronization(pending);
        return pending;
    }

    /** The accounts evicted in one transaction; one DEL after its commit (a rollback drops them, as it drops evictions). */
    private static final class PendingEvictions implements TransactionSynchronization {
        final Object owner;
        final RedisCacheConfig.AccountCacheManager accountCache;
        final Set<UUID> accountIds = new LinkedHashSet<>();

        PendingEvictions(Object owner, RedisCacheConfig.AccountCacheManager accountCache) {
            this.owner = owner;
            this.accountCache = accountCache;
        }

        @Override
        public void afterCommit() {
            accountCache.evictAll(ACCOUNTS_CACHE, accountIds);
        }
    }
}
