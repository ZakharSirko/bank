package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.repository.TransferHistoryRepository;

import java.time.Duration;
import java.time.Instant;
import ua.edu.transfer.common.persistence.DeferredInserts;
import java.sql.Timestamp;
import java.util.List;

/**
 * Records a transition for every saga version: new state and timer, history, the final-outcome event (transfer.events)
 * and metrics. Commands to participants are not sent here; each saga version decides them itself.
 */
@Component
public class SagaRecorder {

    private static final Logger log = LoggerFactory.getLogger(SagaRecorder.class);

    private final TransferHistoryRepository history;
    private final SagaMessenger messenger;
    private final SagaMetrics metrics;
    private final SagaBacklog backlog;
    /** On (app.persistence.deferred-inserts): history rows inserted together before the commit. */
    private final DeferredInserts deferred;

    public SagaRecorder(TransferHistoryRepository history, SagaMessenger messenger, SagaMetrics metrics,
                        SagaBacklog backlog, DeferredInserts deferred) {
        this.deferred = deferred;
        this.history = history;
        this.messenger = messenger;
        this.metrics = metrics;
        this.backlog = backlog;
    }

    /**
     * The credit of a completed transfer came back to the sender: the marker on the transfer and a history entry (same
     * status on both sides); no transition, so no outcome event and no transition metric. Once per transfer.
     */
    boolean creditReturned(Transfer transfer, String reason) {
        Instant now = Instant.now();
        if (!transfer.markCreditReturned(reason, now)) {
            return false;
        }
        saveHistory(new TransferHistory(transfer.getId(), transfer.getStatus(), transfer.getStatus(),
                "CREDIT_RETURNED" + (reason == null ? "" : ":" + reason), now));
        log.warn("Transfer {}: credit returned to the sender ({}), status stays {}", transfer.getId(), reason,
                transfer.getStatus());
        return true;
    }

    void move(Transfer transfer, TransferStatus to, String reason, Instant nextRetryAt) {
        TransferStatus from = transfer.getStatus();
        Instant now = Instant.now();
        transfer.moveTo(to, reason, now, nextRetryAt);
        saveHistory(new TransferHistory(transfer.getId(), from, to, transfer.getReason(), now));
        messenger.publishOutcome(transfer);
        metrics.transition(transfer, from, to, now);
        if (to.isTerminal() && transfer.getCreatedAt() != null) {
            backlog.completed(transfer.getSourceAccountId(), Duration.between(transfer.getCreatedAt(), now)); // adaptive admission (if enabled)
        }
        // ordinary steps at DEBUG (the audit is in transfer_history and history events); compensation, refusal, failure,
        // manual review and reconciliation at INFO: what you need to see in the log during an incident
        boolean notable = to == TransferStatus.COMPENSATING || to == TransferStatus.REJECTED || to == TransferStatus.FAILED
                || to == TransferStatus.ACTION_REQUIRED || to == TransferStatus.MANUAL_REVIEW;
        if (notable || log.isDebugEnabled()) {
            String mode = transfer.getSagaMode() == null ? "" : "/" + transfer.getSagaMode().toLowerCase();
            if (notable) {
                log.info("Transfer {} [{}{}]: {} -> {} ({})", transfer.getId(), transfer.getSagaVersion().api(), mode,
                        from, to, transfer.getReason());
            } else {
                log.debug("Transfer {} [{}{}]: {} -> {} ({})", transfer.getId(), transfer.getSagaVersion().api(), mode,
                        from, to, transfer.getReason());
            }
        }
    }

    /** First history entry of a newly created transfer. */
    void created(Transfer transfer) {
        saveHistory(new TransferHistory(transfer.getId(), null, transfer.getStatus(), null, transfer.getCreatedAt()));
        metrics.transition(transfer, null, transfer.getStatus(), transfer.getCreatedAt());
    }

    /** History rows: through Hibernate, or (deferred inserts on) together with the transaction's other rows at its commit. */
    private void saveHistory(TransferHistory entry) {
        if (deferred.enabled()) {
            deferred.add("transfer_history", HISTORY_COLUMNS, entry.getTransferId(),
                    entry.getFromStatus() == null ? null : entry.getFromStatus().name(), entry.getToStatus().name(),
                    entry.getReason(), Timestamp.from(entry.getOccurredAt()));
        } else {
            history.save(entry);
        }
    }

    private static final List<String> HISTORY_COLUMNS = List.of("transfer_id", "from_status", "to_status", "reason",
            "occurred_at");
}
