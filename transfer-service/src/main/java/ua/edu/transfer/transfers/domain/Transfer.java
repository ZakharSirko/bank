package ua.edu.transfer.transfers.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "transfers")
public class Transfer {

    private static final int REASON_MAX = 100;

    @Id
    private UUID id;

    /** Унікальний у межах ініціатора (індекс ux_transfers_initiator_idempotency_key). */
    @Column(name = "idempotency_key", nullable = false, updatable = false, length = 100)
    private String idempotencyKey;

    /** Хто створив переказ: claim "sub" з JWT. null - перекази, створені до появи автентифікації. */
    @Column(name = "initiator_id", updatable = false)
    private UUID initiatorId;

    @Column(name = "source_account_id", nullable = false, updatable = false)
    private UUID sourceAccountId;

    @Column(name = "destination_account_id", nullable = false, updatable = false)
    private UUID destinationAccountId;

    @Column(nullable = false, updatable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, updatable = false, length = 3)
    private CurrencyCode currency;

    @Column(length = 140, updatable = false)
    private String description;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private TransferStatus status;

    @Column(length = REASON_MAX)
    private String reason;

    /** Скільки разів команду поточного кроку вже відправляли повторно. */
    @Column(nullable = false)
    private int attempts;

    /** Коли сканер має перевірити відповідь учасника; null, якщо крок не очікує відповіді. */
    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    /** Раунд команд саги: збільшується при ручному розв'язанні, щоб нові команди мали нові commandId. */
    @Column(name = "command_round", nullable = false)
    private int commandRound;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    protected Transfer() {
    }

    public static Transfer create(UUID initiatorId, String idempotencyKey, UUID sourceAccountId, UUID destinationAccountId,
                                  BigDecimal amount, CurrencyCode currency, String description,
                                  Instant now, Instant firstRetryAt) {
        Transfer t = new Transfer();
        t.id = UUID.randomUUID();
        t.idempotencyKey = idempotencyKey;
        t.initiatorId = initiatorId;
        t.sourceAccountId = sourceAccountId;
        t.destinationAccountId = destinationAccountId;
        t.amount = amount;
        t.currency = currency;
        t.description = description;
        t.status = TransferStatus.FRAUD_CHECK;
        t.attempts = 0;
        t.nextRetryAt = firstRetryAt;
        t.createdAt = now;
        t.updatedAt = now;
        return t;
    }

    public void moveTo(TransferStatus to, String reason, Instant now, Instant nextRetryAt) {
        this.status = to;
        this.reason = abbreviate(reason);
        this.attempts = 0;
        this.nextRetryAt = nextRetryAt;
        this.updatedAt = now;
    }

    public void startNewCommandRound() {
        this.commandRound++;
    }

    public void scheduleRetry(Instant now, Instant nextRetryAt) {
        this.attempts++;
        this.nextRetryAt = nextRetryAt;
        this.updatedAt = now;
    }

    private static String abbreviate(String s) {
        if (s == null) return null;
        return s.length() <= REASON_MAX ? s : s.substring(0, REASON_MAX);
    }

    public UUID getId() { return id; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public UUID getInitiatorId() { return initiatorId; }
    public UUID getSourceAccountId() { return sourceAccountId; }
    public UUID getDestinationAccountId() { return destinationAccountId; }
    public BigDecimal getAmount() { return amount; }
    public CurrencyCode getCurrency() { return currency; }
    public String getDescription() { return description; }
    public TransferStatus getStatus() { return status; }
    public String getReason() { return reason; }
    public int getAttempts() { return attempts; }
    public int getCommandRound() { return commandRound; }
    public Instant getNextRetryAt() { return nextRetryAt; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
}
