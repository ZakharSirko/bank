package ua.edu.transfer.account.service;

import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.saga.TransactionBookedEvent;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Проводка ledger + подія transaction.events (через outbox) у тій самій транзакції, що й зміна балансу,
 * і вилучення рахунку з кешу. Спільна для саги переказу і поповнень.
 */
@Component
public class LedgerBooking {

    public static final String ACCOUNTS_CACHE = "accounts";

    private final AccountRepository accounts;
    private final LedgerEntryRepository ledger;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final CacheManager cacheManager;

    public LedgerBooking(AccountRepository accounts, LedgerEntryRepository ledger, OutboxService outbox,
                         TopicProperties topics, CacheManager cacheManager) {
        this.accounts = accounts;
        this.ledger = ledger;
        this.outbox = outbox;
        this.topics = topics;
        this.cacheManager = cacheManager;
    }

    /**
     * @param reference             id переказу або поповнення (transfer_id проводки)
     * @param counterpartyAccountId рахунок-контрагент у нашому банку або null (поповнення)
     * @param category              категорія для історії: TRANSFER, DEPOSIT
     */
    public LedgerEntry book(Account a, UUID reference, LedgerEntry.Direction direction, BigDecimal amount,
                            UUID counterpartyAccountId, String category) {
        return publish(a, ledger.save(new LedgerEntry(a, reference, direction, amount, Instant.now())),
                counterpartyAccountId, category);
    }

    /**
     * Відкладене зарахування (app.credits.mode=DEFERRED): проводка CREDIT без зміни балансу і та сама подія для історії;
     * у баланс проводку згорне CreditFolder.
     */
    public LedgerEntry bookPendingCredit(Account a, UUID reference, BigDecimal amount, UUID counterpartyAccountId,
                                         String category) {
        return publish(a, ledger.save(LedgerEntry.pendingCredit(a, reference, amount, Instant.now())),
                counterpartyAccountId, category);
    }

    private LedgerEntry publish(Account a, LedgerEntry entry, UUID counterpartyAccountId, String category) {
        UUID reference = entry.getTransferId();
        LedgerEntry.Direction direction = entry.getDirection();
        BigDecimal amount = entry.getAmount();
        evict(a.getId());

        TransactionBookedEvent.Counterparty counterparty = counterpartyAccountId == null ? null
                : accounts.findById(counterpartyAccountId)
                        .map(o -> new TransactionBookedEvent.Counterparty(o.getName(), o.getIban(), null))
                        .orElse(null);
        UUID eventId = UUID.nameUUIDFromBytes(("booking:" + reference + ":" + a.getId() + ":" + direction)
                .getBytes(StandardCharsets.UTF_8));
        TransactionBookedEvent event = new TransactionBookedEvent(eventId, reference, a.getId(), a.getOwnerId(),
                direction.name(),
                new TransactionBookedEvent.Money(amount, a.getCurrency().name()), counterparty,
                category, List.of(), entry.getBookedAt());
        // ключ = рахунок: події одного рахунку впорядковані в межах партиції
        outbox.enqueue(eventId, "Account", a.getId().toString(), "TransactionBooked",
                topics.transactionEvents(), event);
        return entry;
    }

    /**
     * Видаляє рахунок з кешу. TransactionAwareCacheManagerProxy відкладає це до коміту (раніше інший запит
     * міг би знову закешувати старий баланс), а ResilientCacheManager не дає збою Redis зірвати обробку.
     */
    public void evict(UUID accountId) {
        Cache cache = cacheManager.getCache(ACCOUNTS_CACHE);
        if (cache != null) {
            cache.evict(accountId);
        }
    }
}
