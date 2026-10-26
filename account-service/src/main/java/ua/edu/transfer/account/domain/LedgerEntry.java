package ua.edu.transfer.account.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Незмінна проводка: факт зміни балансу рахунку в межах переказу. Відкладене зарахування (app.credits.mode=DEFERRED) -
 * проводка CREDIT без applied_at і balance_after: у баланс її згортає CreditFolder, тоді ж заповнюються обидва поля.
 */
@Entity
@Table(name = "ledger_entries")
public class LedgerEntry {

    public enum Direction { DEBIT, CREDIT }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_id", nullable = false, updatable = false)
    private UUID accountId;

    @Column(name = "transfer_id", nullable = false, updatable = false)
    private UUID transferId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 6, updatable = false)
    private Direction direction;

    @Column(nullable = false, precision = 19, scale = 4, updatable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 3, updatable = false)
    private CurrencyCode currency;

    /** Баланс після застосування проводки; null - зарахування ще не згорнуте в баланс. */
    @Column(name = "balance_after", precision = 19, scale = 4, updatable = false)
    private BigDecimal balanceAfter;

    @Column(name = "booked_at", nullable = false, updatable = false)
    private Instant bookedAt;

    /** Коли проводку застосовано до балансу; null - відкладене зарахування, ще не згорнуте. */
    @Column(name = "applied_at", updatable = false)
    private Instant appliedAt;

    protected LedgerEntry() {
    }

    public LedgerEntry(Account account, UUID transferId, Direction direction, BigDecimal amount, Instant bookedAt) {
        this.accountId = account.getId();
        this.transferId = transferId;
        this.direction = direction;
        this.amount = amount;
        this.currency = account.getCurrency();
        this.balanceAfter = account.getBalance();
        this.bookedAt = bookedAt;
        this.appliedAt = bookedAt;
    }

    /** Відкладене зарахування: баланс рахунку не змінюється, проводку згорне CreditFolder. */
    public static LedgerEntry pendingCredit(Account account, UUID transferId, BigDecimal amount, Instant bookedAt) {
        LedgerEntry e = new LedgerEntry(account, transferId, Direction.CREDIT, amount, bookedAt);
        e.balanceAfter = null;
        e.appliedAt = null;
        return e;
    }

    public Long getId() { return id; }
    public UUID getAccountId() { return accountId; }
    public UUID getTransferId() { return transferId; }
    public Direction getDirection() { return direction; }
    public BigDecimal getAmount() { return amount; }
    public CurrencyCode getCurrency() { return currency; }
    public BigDecimal getBalanceAfter() { return balanceAfter; }
    public Instant getBookedAt() { return bookedAt; }
    public Instant getAppliedAt() { return appliedAt; }
}
