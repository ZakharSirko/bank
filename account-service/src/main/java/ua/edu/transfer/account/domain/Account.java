package ua.edu.transfer.account.domain;

import jakarta.persistence.*;
import ua.edu.transfer.common.web.error.ConflictException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "accounts")
public class Account {

    public UUID getId() { return id; }
    public UUID getOwnerId() { return ownerId; }
    public String getIban() { return iban; }
    public CurrencyCode getCurrency() { return currency; }
    public String getName() { return name; }
    public BigDecimal getBalance() { return balance; }
    /** null only in cache entries written before the field existed. */
    public BigDecimal getReserved() { return reserved == null ? BigDecimal.ZERO : reserved; }
    public BigDecimal getAvailableBalance() { return balance.subtract(getReserved()); }
    public BigDecimal getDailyLimit() { return dailyLimit; }
    public AccountStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
    /** Credits not yet folded into the balance (DEFERRED); excluded from balance and available funds. */
    public BigDecimal getPendingCredits() { return pendingCredits == null ? BigDecimal.ZERO : pendingCredits; }

    /**
     * Set by AccountService (API response, close check); in the database it is the sum of unapplied CREDIT bookings.
     */
    public void setPendingCredits(BigDecimal pendingCredits) {
        this.pendingCredits = pendingCredits;
    }

    @Id
    private UUID id;

    @Column(name = "owner_id", nullable = false)
    private UUID ownerId;

    @Column(nullable = false, unique = true, length = 34)
    private String iban;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 3)
    private CurrencyCode currency;

    @Column(nullable = false, length = 100)
    private String name;

    /** Changed only by the ledger and the saga, never through CRUD. */
    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal balance;

    /** Sum of active transfer reservations. Never exceeds balance. */
    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal reserved;

    @Column(name = "daily_limit", precision = 19, scale = 2)
    private BigDecimal dailyLimit;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private AccountStatus status;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /** Optimistic locking. A wrapper type so Spring Data can tell a new entity from an existing one. */
    @Version
    private Long version;

    /** Not stored in accounts: the sum of unapplied credits from ledger_entries (see getPendingCredits). */
    @Transient
    private BigDecimal pendingCredits = BigDecimal.ZERO;

    protected Account() {
    }

    public static Account open(UUID ownerId, String iban, CurrencyCode currency,
                               String name, BigDecimal dailyLimit) {
        return open(UUID.randomUUID(), ownerId, iban, currency, name, dailyLimit);
    }

    /** With an id chosen beforehand: with sharding the id picks the database the account is created in. */
    public static Account open(UUID id, UUID ownerId, String iban, CurrencyCode currency,
                               String name, BigDecimal dailyLimit) {
        Account account = new Account();
        account.id = id;
        account.ownerId = ownerId;
        account.iban = iban;
        account.currency = currency;
        account.name = name;
        account.dailyLimit = dailyLimit;
        account.balance = BigDecimal.ZERO.setScale(4);
        account.reserved = BigDecimal.ZERO.setScale(4);
        account.status = AccountStatus.ACTIVE;
        account.createdAt = Instant.now();
        account.updatedAt = account.createdAt;
        return account;
    }

    public void updateDetails(String name, BigDecimal dailyLimit) {
        if (status == AccountStatus.CLOSED) {
            throw new ConflictException("Closed account cannot be modified");
        }
        this.name = name;
        this.dailyLimit = dailyLimit;
        this.updatedAt = Instant.now();
    }

    public void changeStatus(AccountStatus target) {
        if (status == target) {
            return;
        }
        if (status == AccountStatus.CLOSED) {
            throw new ConflictException("Closed account cannot change status");
        }
        if (target == AccountStatus.CLOSED && balance.signum() != 0) {
            throw new ConflictException("Account balance must be zero before closing");
        }
        if (target == AccountStatus.CLOSED && getReserved().signum() != 0) {
            throw new ConflictException("Account has funds reserved for transfers in progress");
        }
        if (target == AccountStatus.CLOSED && getPendingCredits().signum() != 0) {
            throw new ConflictException("Account has incoming credits not yet applied to the balance");
        }
        this.status = target;
        this.updatedAt = Instant.now();
    }

    // Saga operations. Business checks (status, currency, sufficient funds) are done by the command handler,
    // which returns the refusal reason to the orchestrator; only invariants are enforced here.

    public void reserve(BigDecimal amount) {
        requirePositive(amount);
        if (getAvailableBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient available balance on account " + id);
        }
        this.reserved = getReserved().add(amount);
        this.updatedAt = Instant.now();
    }

    public void releaseReserve(BigDecimal amount) {
        requirePositive(amount);
        if (getReserved().compareTo(amount) < 0) {
            throw new IllegalStateException("Cannot release more than reserved on account " + id);
        }
        this.reserved = getReserved().subtract(amount);
        this.updatedAt = Instant.now();
    }

    /** Finalises a debit: the reserved amount leaves the account. */
    public void debitReserved(BigDecimal amount) {
        releaseReserve(amount);
        this.balance = balance.subtract(amount);
    }

    public void credit(BigDecimal amount) {
        requirePositive(amount);
        this.balance = balance.add(amount);
        this.updatedAt = Instant.now();
    }

    private static void requirePositive(BigDecimal amount) {
        if (amount == null || amount.signum() <= 0) {
            throw new IllegalArgumentException("Amount must be positive");
        }
    }

}
