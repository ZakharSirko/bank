package ua.edu.transfer.account.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Незмінна проводка: факт зміни балансу рахунку в межах переказу. */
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

    @Column(name = "balance_after", nullable = false, precision = 19, scale = 4, updatable = false)
    private BigDecimal balanceAfter;

    @Column(name = "booked_at", nullable = false, updatable = false)
    private Instant bookedAt;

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
    }

    public Long getId() { return id; }
    public UUID getAccountId() { return accountId; }
    public UUID getTransferId() { return transferId; }
    public Direction getDirection() { return direction; }
    public BigDecimal getAmount() { return amount; }
    public CurrencyCode getCurrency() { return currency; }
    public BigDecimal getBalanceAfter() { return balanceAfter; }
    public Instant getBookedAt() { return bookedAt; }
}
