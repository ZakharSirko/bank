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
    public BigDecimal getDailyLimit() { return dailyLimit; }
    public AccountStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }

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
        this.status = target;
        this.updatedAt = Instant.now();
    }

}
