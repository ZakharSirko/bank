package ua.edu.transfer.account.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Резерв коштів під переказ. Життєвий цикл: RESERVED -> CONFIRMED (списано) або RESERVED -> RELEASED (знято).
 * Запис RELEASED без попереднього RESERVED - "надгробок" для запізнілої ReserveFunds.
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

    /** Оптимістичний замок: зміна резерву за застарілою копією завершується помилкою, а не тихим перезаписом. */
    @Version
    private Long version;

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
