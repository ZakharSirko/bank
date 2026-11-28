package ua.edu.transfer.account.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Immutable booking: one balance change of an account within a transfer. A deferred credit (app.credits.mode=DEFERRED)
 * is a CREDIT without applied_at and balance_after; CreditFolder folds it into the balance and fills both.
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

    /** Balance after this booking; null while the credit is not folded yet. */
    @Column(name = "balance_after", precision = 19, scale = 4, updatable = false)
    private BigDecimal balanceAfter;

    @Column(name = "booked_at", nullable = false, updatable = false)
    private Instant bookedAt;

    /** When the booking reached the balance; null for a deferred credit not folded yet. */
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

    /** Deferred credit: the balance does not change, CreditFolder folds the booking later. */
    public static LedgerEntry pendingCredit(Account account, UUID transferId, BigDecimal amount, Instant bookedAt) {
        LedgerEntry entry = new LedgerEntry(account, transferId, Direction.CREDIT, amount, bookedAt);
        entry.balanceAfter = null;
        entry.appliedAt = null;
        return entry;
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
