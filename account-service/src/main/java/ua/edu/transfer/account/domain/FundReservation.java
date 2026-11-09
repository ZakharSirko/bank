package ua.edu.transfer.account.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A hold for a transfer. Lifecycle: RESERVED -> CONFIRMED (debited) or RESERVED -> RELEASED (released).
 * A RELEASED row without a prior RESERVED is a tombstone that stops a late ReserveFunds.
 */
@Entity
@Table(name = "fund_reservations")
public class FundReservation {

    public enum Status { RESERVED, CONFIRMED, RELEASED }

    @Id
    @Column(name = "transfer_id")
    private UUID transferId;

    @Column(name = "account_id", nullable = false)
    private UUID accountId;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 3)
    private CurrencyCode currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private Status status;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /** Optimistic lock: changing the reservation from a stale copy fails instead of silently overwriting it. */
    @Version
    private Long version;

    /**
     * A credit of this transfer on another shard was started (v1/v2 with sharding): set before the credit is booked
     * there, cleared only when that credit was refused. A claimed reservation cannot be released; the debit is allowed.
     */
    @Column(name = "credit_claimed_at")
    private Instant creditClaimedAt;

    protected FundReservation() {
    }

    private FundReservation(UUID transferId, UUID accountId, BigDecimal amount, CurrencyCode currency, Status status) {
        this.transferId = transferId;
        this.accountId = accountId;
        this.amount = amount;
        this.currency = currency;
        this.status = status;
        this.createdAt = Instant.now();
        this.updatedAt = createdAt;
    }

    public static FundReservation reserved(UUID transferId, UUID accountId, BigDecimal amount, CurrencyCode currency) {
        return new FundReservation(transferId, accountId, amount, currency, Status.RESERVED);
    }

    public static FundReservation tombstone(UUID transferId, UUID accountId, BigDecimal amount, CurrencyCode currency) {
        return new FundReservation(transferId, accountId, amount, currency, Status.RELEASED);
    }

    public void confirm() {
        moveTo(Status.CONFIRMED);
    }

    public void release() {
        moveTo(Status.RELEASED);
    }

    public void claimCredit() {
        if (creditClaimedAt == null) {
            creditClaimedAt = Instant.now();
            updatedAt = creditClaimedAt;
        }
    }

    public void unclaimCredit() {
        if (creditClaimedAt != null) {
            creditClaimedAt = null;
            updatedAt = Instant.now();
        }
    }

    public boolean isCreditClaimed() {
        return creditClaimedAt != null;
    }

    private void moveTo(Status target) {
        if (status != Status.RESERVED) {
            throw new IllegalStateException("Reservation for transfer " + transferId + " is already " + status);
        }
        this.status = target;
        this.updatedAt = Instant.now();
    }

    public UUID getTransferId() { return transferId; }
    public UUID getAccountId() { return accountId; }
    public BigDecimal getAmount() { return amount; }
    public CurrencyCode getCurrency() { return currency; }
    public Status getStatus() { return status; }
}
