package ua.edu.transfer.fraud.domain;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

/** Рахунок у чорному списку: переказ з нього або на нього відхиляється. */
@Entity
@Table(name = "blocked_accounts")
public class BlockedAccount {

    @Id
    @Column(name = "account_id")
    private UUID accountId;

    @Column(nullable = false, length = 200)
    private String reason;

    @Column(name = "added_by", nullable = false, length = 100)
    private String addedBy;

    @Column(name = "added_at", nullable = false)
    private Instant addedAt;

    protected BlockedAccount() {
    }

    public BlockedAccount(UUID accountId, String reason, String addedBy, Instant addedAt) {
        this.accountId = accountId;
        this.reason = reason;
        this.addedBy = addedBy;
        this.addedAt = addedAt;
    }

    public UUID getAccountId() { return accountId; }
    public String getReason() { return reason; }
    public String getAddedBy() { return addedBy; }
    public Instant getAddedAt() { return addedAt; }
}
