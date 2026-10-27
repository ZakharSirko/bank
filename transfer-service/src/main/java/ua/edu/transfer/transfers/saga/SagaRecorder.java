package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.repository.TransferHistoryRepository;

import java.time.Instant;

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

    public SagaRecorder(TransferHistoryRepository history, SagaMessenger messenger, SagaMetrics metrics) {
        this.history = history;
        this.messenger = messenger;
        this.metrics = metrics;
    }

    void move(Transfer t, TransferStatus to, String reason, Instant nextRetryAt) {
        TransferStatus from = t.getStatus();
        Instant now = Instant.now();
        t.moveTo(to, reason, now, nextRetryAt);
        history.save(new TransferHistory(t.getId(), from, to, t.getReason(), now));
        messenger.publishOutcome(t);
        metrics.transition(t, from, to, now);
        // ordinary steps at DEBUG (the audit is in transfer_history and history events); compensation, refusal, failure,
        // manual review and reconciliation at INFO: what you need to see in the log during an incident
        boolean notable = to == TransferStatus.COMPENSATING || to == TransferStatus.REJECTED || to == TransferStatus.FAILED
                || to == TransferStatus.ACTION_REQUIRED || to == TransferStatus.MANUAL_REVIEW;
        if (notable || log.isDebugEnabled()) {
            String mode = t.getSagaMode() == null ? "" : "/" + t.getSagaMode().toLowerCase();
            if (notable) {
                log.info("Transfer {} [{}{}]: {} -> {} ({})", t.getId(), t.getSagaVersion().api(), mode, from, to, t.getReason());
            } else {
                log.debug("Transfer {} [{}{}]: {} -> {} ({})", t.getId(), t.getSagaVersion().api(), mode, from, to, t.getReason());
            }
        }
    }

    /** First history entry of a newly created transfer. */
    void created(Transfer t) {
        history.save(new TransferHistory(t.getId(), null, t.getStatus(), null, t.getCreatedAt()));
        metrics.transition(t, null, t.getStatus(), t.getCreatedAt());
    }
}
