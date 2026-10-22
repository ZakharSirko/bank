package ua.edu.transfer.account.service;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.UpdateAccountRequest;
import ua.edu.transfer.account.exception.AccountNotFoundException;
import ua.edu.transfer.account.exception.InvalidRequestException;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.AccountSpecifications;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;

import java.util.Set;
import java.util.UUID;

@Service
@Transactional(readOnly = true)
public class AccountService {

    static final Set<String> SORTABLE = Set.of("createdAt", "name", "balance", "currency", "status");

    private final AccountRepository repository;
    private final OutboxService outbox;

    public AccountService(AccountRepository repository, OutboxService outbox) {
        this.repository = repository;
        this.outbox = outbox;
    }

    @CachePut(cacheNames = "accounts", key = "#result.id")
    @Transactional
    public Account create(CreateAccountRequest req) {
        Account account = Account.open(
                req.ownerId(), IbanGenerator.next(),
                req.currency(), req.name(), req.dailyLimit());
        Account saved = repository.save(account);
        outbox.record("AccountOpened", saved);
        return saved;
    }

    @Cacheable(cacheNames = "accounts", key = "#p0")
    public Account get(UUID id) {
        return repository.findById(id)
                .orElseThrow(() -> new AccountNotFoundException(id));
    }

    public Page<Account> search(AccountFilter filter, Pageable pageable) {
        if (filter.minBalance() != null && filter.maxBalance() != null
                && filter.minBalance().compareTo(filter.maxBalance()) > 0) {
            throw new InvalidRequestException("minBalance must not be greater than maxBalance");
        }
        pageable.getSort().forEach(order -> {
            if (!SORTABLE.contains(order.getProperty())) {
                throw new InvalidRequestException("Sorting by '" + order.getProperty()
                        + "' is not supported. Allowed: " + SORTABLE);
            }
        });
        return repository.findAll(AccountSpecifications.from(filter), pageable);
    }

    @CachePut(cacheNames = "accounts", key = "#p0")
    @Transactional
    public Account update(UUID id, UpdateAccountRequest req) {
        Account account = get(id);
        account.updateDetails(req.name(), req.dailyLimit());
        outbox.record("AccountUpdated", account);             // +
        return account;
    }

    @CachePut(cacheNames = "accounts", key = "#p0")
    @Transactional
    public Account changeStatus(UUID id, AccountStatus status) {
        Account account = get(id);
        applyStatus(account, status);
        return account;
    }

    @CacheEvict(cacheNames = "accounts", key = "#p0")
    @Transactional
    public void close(UUID id) {get(id).changeStatus(AccountStatus.CLOSED);}

    private void applyStatus(Account account, AccountStatus target) {
        AccountStatus before = account.getStatus();
        account.changeStatus(target);
        if (before != account.getStatus()) {
            outbox.record("AccountStatusChanged", account);
        }
    }

}
