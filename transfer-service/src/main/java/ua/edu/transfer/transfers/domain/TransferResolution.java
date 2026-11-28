package ua.edu.transfer.transfers.domain;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

/** Audit of a manual resolution of a transfer in ACTION_REQUIRED. */
@Entity
@Table(name = "transfer_resolutions")
public class TransferResolution {

    public enum Action { COMPLETE, ROLLBACK }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "transfer_id", nullable = false, updatable = false)
    private UUID transferId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20, updatable = false)
    private Action action;

    @Column(name = "operator_id", nullable = false, updatable = false)
    private UUID operatorId;

    @Column(nullable = false, length = 200, updatable = false)
    private String comment;

    @Column(name = "from_reason", length = 100, updatable = false)
    private String fromReason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected TransferResolution() {
    }

    public TransferResolution(UUID transferId, Action action, UUID operatorId, String comment, String fromReason,
                              Instant createdAt) {
        this.transferId = transferId;
        this.action = action;
        this.operatorId = operatorId;
        this.comment = comment;
        this.fromReason = fromReason;
        this.createdAt = createdAt;
    }

    public Long getId() { return id; }
    public UUID getTransferId() { return transferId; }
    public Action getAction() { return action; }
    public UUID getOperatorId() { return operatorId; }
    public String getComment() { return comment; }
    public String getFromReason() { return fromReason; }
    public Instant getCreatedAt() { return createdAt; }
}
