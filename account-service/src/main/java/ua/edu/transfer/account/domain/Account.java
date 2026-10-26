package ua.edu.transfer.account.domain;

import jakarta.persistence.*;
import ua.edu.transfer.account.exception.ConflictException;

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
    /** null лише для записів кешу, створених до появи поля. */
    public BigDecimal getReserved() { return reserved == null ? BigDecimal.ZERO : reserved; }
    public BigDecimal getAvailableBalance() { return balance.subtract(getReserved()); }
    public BigDecimal getDailyLimit() { return dailyLimit; }
    public AccountStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
    /** Ще не згорнуті в баланс зарахування (DEFERRED); у балансі й доступних коштах їх немає. */
    public BigDecimal getPendingCredits() { return pendingCredits == null ? BigDecimal.ZERO : pendingCredits; }

    /** Заповнює AccountService (для відповіді API і перевірки закриття); у БД - сума незгорнутих проводок CREDIT. */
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

    /** Змінюється лише через ledger/сагу (наступні етапи), не через CRUD. */
    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal balance;

    /** Сума активних резервів під перекази (сага). Не може перевищувати balance. */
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

    /** Optimistic locking. Wrapper-тип, щоб Spring Data коректно визначав «нову» сутність. */
    @Version
    private Long version;

    /** Не зберігається в accounts: сума незгорнутих зарахувань з ledger_entries (див. getPendingCredits). */
    @Transient
    private BigDecimal pendingCredits = BigDecimal.ZERO;

    protected Account() {
    }

    public static Account open(UUID ownerId, String iban, CurrencyCode currency,
                               String name, BigDecimal dailyLimit) {
        Account a = new Account();
        a.id = UUID.randomUUID();
        a.ownerId = ownerId;
        a.iban = iban;
        a.currency = currency;
        a.name = name;
        a.dailyLimit = dailyLimit;
        a.balance = BigDecimal.ZERO.setScale(4);
        a.reserved = BigDecimal.ZERO.setScale(4);
        a.status = AccountStatus.ACTIVE;
        a.createdAt = Instant.now();
        a.updatedAt = a.createdAt;
        return a;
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

    // Операції саги. Бізнес-перевірки (статус, валюта, достатність) робить обробник команд,
    // щоб повернути оркестратору причину відмови; тут лише інваріанти.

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

    /** Фіналізація списання: зарезервована сума залишає рахунок. */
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
