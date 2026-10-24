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

    @Enumerated(EnumType.STRING)
    @Column(name = "saga_version", nullable = false, updatable = false, length = 20)
    private SagaVersion sagaVersion = SagaVersion.ORCHESTRATION;

    /** v3: результат антифроду (APPROVED / REVIEW / REJECTED) і резерву (RESERVED / FAILED), поки обидва не відомі. */
    @Column(name = "fraud_outcome", length = 10)
    private String fraudOutcome;

    @Column(name = "funds_outcome", length = 10)
    private String fundsOutcome;

    /** v3 (RASS): обраний режим, оцінка ризику p̂, кошик ознак і причина рішення. */
    @Column(name = "saga_mode", length = 12)
    private String sagaMode;

    @Column(name = "risk_estimate", precision = 6, scale = 5)
    private java.math.BigDecimal riskEstimate;

    @Column(name = "risk_bucket", length = 30)
    private String riskBucket;

    @Column(name = "decision_reason", length = 40)
    private String decisionReason;

    @Column(name = "risk_observed", nullable = false)
    private boolean riskObserved;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    /** Перший перехід у кінцевий стан (для тривалості саги end-to-end). */
    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    protected Transfer() {
    }

    public static Transfer create(UUID initiatorId, String idempotencyKey, UUID sourceAccountId, UUID destinationAccountId,
                                  BigDecimal amount, CurrencyCode currency, String description,
                                  Instant now, Instant firstRetryAt) {
        return create(SagaVersion.ORCHESTRATION, TransferStatus.FRAUD_CHECK, initiatorId, idempotencyKey,
                sourceAccountId, destinationAccountId, amount, currency, description, now, firstRetryAt);
    }

    public static Transfer create(SagaVersion version, TransferStatus initialStatus, UUID initiatorId, String idempotencyKey,
                                  UUID sourceAccountId, UUID destinationAccountId, BigDecimal amount, CurrencyCode currency,
                                  String description, Instant now, Instant firstRetryAt) {
        Transfer t = new Transfer();
        t.sagaVersion = version;
        t.id = UUID.randomUUID();
        t.idempotencyKey = idempotencyKey;
        t.initiatorId = initiatorId;
        t.sourceAccountId = sourceAccountId;
        t.destinationAccountId = destinationAccountId;
        t.amount = amount;
        t.currency = currency;
        t.description = description;
        t.status = initialStatus;
        t.attempts = 0;
        t.nextRetryAt = firstRetryAt;
        t.createdAt = now;
        t.updatedAt = now;
        return t;
    }

    public void moveTo(TransferStatus to, String reason, Instant now, Instant nextRetryAt) {
        if (to.isTerminal() && completedAt == null) {
            this.completedAt = now;
        }
        this.status = to;
        this.reason = abbreviate(reason);
        this.attempts = 0;
        this.nextRetryAt = nextRetryAt;
        this.updatedAt = now;
    }

    /** v3: рішення RASS для цього переказу. */
    public void decideMode(String mode, double riskEstimate, String bucket, String reason) {
        this.sagaMode = mode;
        this.riskEstimate = java.math.BigDecimal.valueOf(riskEstimate).setScale(5, java.math.RoundingMode.HALF_UP);
        this.riskBucket = bucket;
        this.decisionReason = reason;
    }

    /** v3: результат переказу враховано в оцінці ризику (рівно один раз на переказ). */
    public boolean markRiskObserved() {
        if (riskObserved) {
            return false;
        }
        riskObserved = true;
        return true;
    }

    /** Причина без зміни стану (v3: антифрод уже відповів, а резерв ще ні). */
    public void noteReason(String reason) {
        this.reason = abbreviate(reason);
    }

    /** v3: запам'ятовує результат одного з паралельних кроків. */
    public void recordOutcomes(String fraudOutcome, String fundsOutcome) {
        this.fraudOutcome = fraudOutcome;
        this.fundsOutcome = fundsOutcome;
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
    public Instant getCompletedAt() { return completedAt; }
    public SagaVersion getSagaVersion() { return sagaVersion; }
    public String getFraudOutcome() { return fraudOutcome; }
    public String getFundsOutcome() { return fundsOutcome; }
    public String getSagaMode() { return sagaMode; }
    public java.math.BigDecimal getRiskEstimate() { return riskEstimate; }
    public String getRiskBucket() { return riskBucket; }
    public String getDecisionReason() { return decisionReason; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
}
