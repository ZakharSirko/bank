package ua.edu.transfer.account.service;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import ua.edu.transfer.account.dto.ScrollCursor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.UpdateAccountRequest;
import ua.edu.transfer.account.exception.AccountNotFoundException;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.AccountSpecifications;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.sharding.ShardKey;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Service
@Transactional(readOnly = true)
public class AccountService {

    static final Set<String> SORTABLE = Set.of("createdAt", "name", "balance", "currency", "status");

    private final AccountRepository repository;
    private final OutboxService outbox;
    private final LedgerEntryRepository ledger;
    private final AccountStatusGuard statusGuard;

    public AccountService(AccountRepository repository, OutboxService outbox, LedgerEntryRepository ledger,
                          AccountStatusGuard statusGuard) {
        this.repository = repository;
        this.outbox = outbox;
        this.ledger = ledger;
        this.statusGuard = statusGuard;
    }

    @CachePut(cacheNames = "accounts", key = "#result.id")
    @Transactional
    public Account create(@ShardKey UUID id, String iban, CreateAccountRequest req) {
        Account account = Account.open(id,
                req.ownerId(), iban,
                req.currency(), req.name(), req.dailyLimit());
        Account saved = repository.save(account);
        outbox.record("AccountOpened", saved);
        return saved;
    }

    @Cacheable(cacheNames = "accounts", key = "#p0")
    public Account get(@ShardKey UUID id) {
        Account account = repository.findById(id)
                .orElseThrow(() -> new AccountNotFoundException(id));
        account.setPendingCredits(ledger.sumPending(id));
        return account;
    }

    public Page<Account> search(AccountFilter filter, Pageable pageable) {
        checkBalanceRange(filter);
        pageable.getSort().forEach(order -> {
            if (!SORTABLE.contains(order.getProperty())) {
                throw new InvalidRequestException("Sorting by '" + order.getProperty()
                        + "' is not supported. Allowed: " + SORTABLE);
            }
        });
        Page<Account> page = repository.findAll(AccountSpecifications.from(filter), pageable);
        withPendingCredits(page.getContent());
        return page;
    }

    /** Keyset order of {@link #scroll}: newest first, id as the tie-breaker. */
    public static final Sort SCROLL_ORDER = Sort.by(Sort.Order.desc("createdAt"), Sort.Order.desc("id"));

    /**
     * Keyset listing: up to limit accounts after the cursor (null: from the start) in {@link #SCROLL_ORDER}. The cost does
     * not grow with the position, unlike an offset page (index on (created_at, id)).
     */
    public List<Account> scroll(AccountFilter filter, ScrollCursor after, int limit) {
        checkBalanceRange(filter);
        Specification<Account> spec = AccountSpecifications.from(filter);
        if (after != null) {
            spec = spec.and(AccountSpecifications.before(after.createdAt(), after.id()));
        }
        List<Account> accounts = repository.findBy(spec, query -> query.sortBy(SCROLL_ORDER).limit(limit).all());
        withPendingCredits(accounts);
        return accounts;
    }

    private static void checkBalanceRange(AccountFilter filter) {
        if (filter.minBalance() != null && filter.maxBalance() != null
                && filter.minBalance().compareTo(filter.maxBalance()) > 0) {
            throw new InvalidRequestException("minBalance must not be greater than maxBalance");
        }
    }

    private void withPendingCredits(List<Account> accounts) {
        if (accounts.isEmpty()) {
            return;
        }
        Map<UUID, BigDecimal> pending = new HashMap<>();
        for (Object[] row : ledger.sumPendingByAccount(accounts.stream().map(Account::getId).toList())) {
            pending.put((UUID) row[0], (BigDecimal) row[1]);
        }
        accounts.forEach(account -> account.setPendingCredits(pending.getOrDefault(account.getId(), BigDecimal.ZERO)));
    }

    @CachePut(cacheNames = "accounts", key = "#p0")
    @Transactional
    public Account update(@ShardKey UUID id, UpdateAccountRequest req) {
        Account account = get(id);
        account.updateDetails(req.name(), req.dailyLimit());
        outbox.record("AccountUpdated", account);             // +
        return account;
    }

    @CachePut(cacheNames = "accounts", key = "#p0")
    @Transactional
    public Account changeStatus(@ShardKey UUID id, AccountStatus status) {
        Account account = lockForStatusChange(id);
        applyStatus(account, status);
        return account;
    }

    @CacheEvict(cacheNames = "accounts", key = "#p0")
    @Transactional
    public void close(@ShardKey UUID id) {
        // published like any other status change (the account directory of the other shards learns about it)
        applyStatus(lockForStatusChange(id), AccountStatus.CLOSED);
    }

    /**
     * Status change: the account row, then the exclusive advisory lock, which waits for deferred credits in flight (they
     * check the status without the row lock); after it the sum of unapplied credits is final (an account can only be
     * closed without any).
     */
    private Account lockForStatusChange(UUID id) {
        Account account = repository.lockById(id).orElseThrow(() -> new AccountNotFoundException(id));
        statusGuard.exclusiveForStatusChange(id);
        account.setPendingCredits(ledger.sumPending(id));
        return account;
    }

    private void applyStatus(Account account, AccountStatus target) {
        AccountStatus before = account.getStatus();
        account.changeStatus(target);
        if (before != account.getStatus()) {
            outbox.record("AccountStatusChanged", account);
        }
    }

}
