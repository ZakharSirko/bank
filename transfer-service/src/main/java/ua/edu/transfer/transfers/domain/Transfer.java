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

    /** Unique per initiator (index ux_transfers_initiator_idempotency_key). */
    @Column(name = "idempotency_key", nullable = false, updatable = false, length = 100)
    private String idempotencyKey;

    /** Who created the transfer: the JWT "sub". null for transfers created before authentication existed. */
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

    /** How many times the current step's command has been re-sent. */
    @Column(nullable = false)
    private int attempts;

    /** When the timeout scanner should check for the participant's reply; null when the step waits for none. */
    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    /** Saga command round: incremented on manual resolution so new commands get new commandIds. */
    @Column(name = "command_round", nullable = false)
    private int commandRound;

    @Enumerated(EnumType.STRING)
    @Column(name = "saga_version", nullable = false, updatable = false, length = 20)
    private SagaVersion sagaVersion = SagaVersion.ORCHESTRATION;

    /**
     * v3: fraud outcome (APPROVED / REVIEW / REJECTED) and reserve outcome (RESERVED / FAILED) until both are known.
     */
    @Column(name = "fraud_outcome", length = 10)
    private String fraudOutcome;

    @Column(name = "funds_outcome", length = 10)
    private String fundsOutcome;

    /** v3 (RASS): chosen mode, risk estimate p-hat, feature bucket and decision reason. */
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

    /** First entry into a terminal state (end-to-end saga duration). */
    @Column(name = "completed_at")
    private Instant completedAt;

    /** v3 asynchronous credit returned to the sender (the status stays COMPLETED); null when it was not. */
    @Column(name = "credit_returned_at")
    private Instant creditReturnedAt;

    @Column(name = "credit_return_reason", length = 100)
    private String creditReturnReason;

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
        Transfer transfer = new Transfer();
        transfer.sagaVersion = version;
        transfer.id = UUID.randomUUID();
        transfer.idempotencyKey = idempotencyKey;
        transfer.initiatorId = initiatorId;
        transfer.sourceAccountId = sourceAccountId;
        transfer.destinationAccountId = destinationAccountId;
        transfer.amount = amount;
        transfer.currency = currency;
        transfer.description = description;
        transfer.status = initialStatus;
        transfer.attempts = 0;
        transfer.nextRetryAt = firstRetryAt;
        transfer.createdAt = now;
        transfer.updatedAt = now;
        return transfer;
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

    /** v3: the RASS decision for this transfer. */
    public void decideMode(String mode, double riskEstimate, String bucket, String reason) {
        this.sagaMode = mode;
        this.riskEstimate = java.math.BigDecimal.valueOf(riskEstimate).setScale(5, java.math.RoundingMode.HALF_UP);
        this.riskBucket = bucket;
        this.decisionReason = reason;
    }

    /** v3: the outcome was fed to the risk estimate (exactly once per transfer). */
    public boolean markRiskObserved() {
        if (riskObserved) {
            return false;
        }
        riskObserved = true;
        return true;
    }

    /** A reason without a state change (v3: the fraud check replied, the reservation not yet). */
    public void noteReason(String reason) {
        this.reason = abbreviate(reason);
    }

    /** v3: records the outcome of one of the parallel steps. */
    public void recordOutcomes(String fraudOutcome, String fundsOutcome) {
        this.fraudOutcome = fraudOutcome;
        this.fundsOutcome = fundsOutcome;
    }

    public void startNewCommandRound() {
        this.commandRound++;
    }

    /** Records that the credit came back to the sender; false when it was already recorded (idempotent). */
    public boolean markCreditReturned(String reason, Instant at) {
        if (creditReturnedAt != null) {
            return false;
        }
        creditReturnedAt = at;
        creditReturnReason = reason == null ? "RETURNED" : reason.length() > 100 ? reason.substring(0, 100) : reason;
        return true;
    }

    public Instant getCreditReturnedAt() { return creditReturnedAt; }

    public String getCreditReturnReason() { return creditReturnReason; }

    /** Moves a pending step deadline later without counting an attempt (the participant reported a delay). */
    public void postponeRetry(Instant nextRetryAt) {
        if (this.nextRetryAt != null && nextRetryAt.isAfter(this.nextRetryAt)) {
            this.nextRetryAt = nextRetryAt;
        }
    }

    public void scheduleRetry(Instant now, Instant nextRetryAt) {
        this.attempts++;
        this.nextRetryAt = nextRetryAt;
        this.updatedAt = now;
    }

    private static String abbreviate(String text) {
        if (text == null) return null;
        return text.length() <= REASON_MAX ? text : text.substring(0, REASON_MAX);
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
