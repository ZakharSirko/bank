package ua.edu.transfer.transfers.domain;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "transfer_history")
public class TransferHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "transfer_id", nullable = false, updatable = false)
    private UUID transferId;

    @Enumerated(EnumType.STRING)
    @Column(name = "from_status", length = 20, updatable = false)
    private TransferStatus fromStatus;

    @Enumerated(EnumType.STRING)
    @Column(name = "to_status", nullable = false, length = 20, updatable = false)
    private TransferStatus toStatus;

    @Column(length = 100, updatable = false)
    private String reason;

    @Column(name = "occurred_at", nullable = false, updatable = false)
    private Instant occurredAt;

    protected TransferHistory() {
    }

    public TransferHistory(UUID transferId, TransferStatus fromStatus, TransferStatus toStatus,
                           String reason, Instant occurredAt) {
        this.transferId = transferId;
        this.fromStatus = fromStatus;
        this.toStatus = toStatus;
        this.reason = reason;
        this.occurredAt = occurredAt;
    }

    public Long getId() { return id; }
    public UUID getTransferId() { return transferId; }
    public TransferStatus getFromStatus() { return fromStatus; }
    public TransferStatus getToStatus() { return toStatus; }
    public String getReason() { return reason; }
    public Instant getOccurredAt() { return occurredAt; }
}
