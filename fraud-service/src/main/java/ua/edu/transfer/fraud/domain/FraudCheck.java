package ua.edu.transfer.fraud.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Результат перевірки одного переказу. Незмінний після запису. */
@Entity
@Table(name = "fraud_checks")
public class FraudCheck {

    @Id
    @Column(name = "transfer_id")
    private UUID transferId;

    @Column(name = "command_id", nullable = false, unique = true, updatable = false)
    private UUID commandId;

    @Column(name = "initiator_key", nullable = false, updatable = false)
    private UUID initiatorKey;

    @Column(name = "initiator_id", updatable = false)
    private UUID initiatorId;

    @Column(name = "source_account_id", nullable = false, updatable = false)
    private UUID sourceAccountId;

    @Column(name = "destination_account_id", nullable = false, updatable = false)
    private UUID destinationAccountId;

    @Column(nullable = false, precision = 19, scale = 4, updatable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 3, updatable = false)
    private CurrencyCode currency;

    @Column(nullable = false, updatable = false)
    private int score;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10, updatable = false)
    private Decision decision;

    @Column(length = 500, updatable = false)
    private String rules;

    @Column(name = "checked_at", nullable = false, updatable = false)
    private Instant checkedAt;

    protected FraudCheck() {
    }

    public FraudCheck(UUID transferId, UUID commandId, UUID initiatorKey, UUID initiatorId, UUID sourceAccountId,
                      UUID destinationAccountId, BigDecimal amount, CurrencyCode currency, int score,
                      Decision decision, String rules, Instant checkedAt) {
        this.transferId = transferId;
        this.commandId = commandId;
        this.initiatorKey = initiatorKey;
        this.initiatorId = initiatorId;
        this.sourceAccountId = sourceAccountId;
        this.destinationAccountId = destinationAccountId;
        this.amount = amount;
        this.currency = currency;
        this.score = score;
        this.decision = decision;
        this.rules = rules;
        this.checkedAt = checkedAt;
    }

    public UUID getTransferId() { return transferId; }
    public UUID getCommandId() { return commandId; }
    public UUID getInitiatorKey() { return initiatorKey; }
    public UUID getInitiatorId() { return initiatorId; }
    public UUID getSourceAccountId() { return sourceAccountId; }
    public UUID getDestinationAccountId() { return destinationAccountId; }
    public BigDecimal getAmount() { return amount; }
    public CurrencyCode getCurrency() { return currency; }
    public int getScore() { return score; }
    public Decision getDecision() { return decision; }
    public String getRules() { return rules; }
    public Instant getCheckedAt() { return checkedAt; }
}
