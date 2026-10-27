package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.common.messaging.ProcessedMessageStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.domain.TransferResolution;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.ReviewDecision;
import ua.edu.transfer.common.web.error.ConflictException;
import ua.edu.transfer.transfers.exception.TransferNotFoundException;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.repository.TransferResolutionRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Transfer saga orchestrator.
 * <ul>
 *   <li>Each method is one transaction: the state change, the history entry, the outbox messages and (for replies) the
 *       "processed" mark commit together.</li>
 *   <li>The transfer row is locked (SELECT ... FOR UPDATE), so replies, duplicates and the timeout scanner for one
 *       transfer run one at a time.</li>
 * </ul>
 */
@Service
public class TransferSagaService {

    private static final Logger log = LoggerFactory.getLogger(TransferSagaService.class);
    private static final Logger audit = LoggerFactory.getLogger("transfer.audit");
    static final String CONSUMER = "transfer-saga";

    static final String CHOREOGRAPHY_CONSUMER = "transfer-choreography";

    private final TransferRepository transfers;
    private final ProcessedMessageStore processed;
    private final SagaMessenger messenger;
    private final SagaRecorder recorder;
    private final SagaProperties props;
    private final TransferResolutionRepository resolutions;
    private final ChoreographySaga choreography;
    private final RassSaga rass;
    private final SagaBacklog backlog;

    public TransferSagaService(TransferRepository transfers, ProcessedMessageStore processed, SagaMessenger messenger,
                               SagaRecorder recorder, SagaProperties props, TransferResolutionRepository resolutions,
                               ChoreographySaga choreography, RassSaga rass, SagaBacklog backlog) {
        this.transfers = transfers;
        this.processed = processed;
        this.messenger = messenger;
        this.recorder = recorder;
        this.props = props;
        this.resolutions = resolutions;
        this.choreography = choreography;
        this.rass = rass;
        this.backlog = backlog;
    }

    /** Handles a participant reply (from Kafka). Safe against redelivery and late replies. */
    @Transactional
    public HandleResult handle(UUID messageId, UUID transferId, SagaMessageType type, String reason) {
        Optional<Transfer> found = transfers.lockById(transferId);
        if (found.isEmpty()) {
            log.warn("Message {} ({}) refers to unknown transfer {}", messageId, type, transferId);
            return HandleResult.UNKNOWN_TRANSFER;
        }
        Transfer t = found.get();

        if (!processed.markProcessed(CONSUMER, messageId)) {
            log.info("Duplicate message {} ({}) for transfer {} skipped", messageId, type, transferId);
            return HandleResult.DUPLICATE;
        }
        if (t.getSagaVersion() == SagaVersion.PARALLEL) {
            return rass.handle(t, type, reason);
        }
        if (t.getSagaVersion() == SagaVersion.CHOREOGRAPHY) {
            log.info("Reply {} ignored for transfer {}: v2 is driven by choreography events", type, transferId);
            return HandleResult.IGNORED;
        }

        Optional<TransferStatus> next = SagaTransitions.next(t.getStatus(), type);
        if (next.isEmpty()) {
            log.info("Message {} ignored for transfer {}: not expected in status {}", type, transferId, t.getStatus());
            return HandleResult.IGNORED;
        }
        transition(t, next.get(), effectiveReason(t, type, next.get(), reason));
        return HandleResult.APPLIED;
    }

    /** Operator decision for a transfer in MANUAL_REVIEW. */
    @Transactional
    public Transfer review(UUID transferId, ReviewDecision decision, String comment) {
        Transfer t = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (t.getStatus() != TransferStatus.MANUAL_REVIEW) {
            throw new ConflictException("Transfer is in status " + t.getStatus()
                    + "; review is possible only in MANUAL_REVIEW");
        }
        SagaMessageType type = decision == ReviewDecision.APPROVE
                ? SagaMessageType.REVIEW_APPROVED : SagaMessageType.REVIEW_REJECTED;
        switch (t.getSagaVersion()) {
            case CHOREOGRAPHY -> choreography.review(t, type, comment);
            case PARALLEL -> rass.operator(t, type, comment == null || comment.isBlank() ? type.name() : comment);
            default -> {
                TransferStatus next = SagaTransitions.next(t.getStatus(), type).orElseThrow();
                transition(t, next, effectiveReason(t, type, next, comment));
            }
        }
        return t;
    }

    /** v2: a choreography participant event -> transfer status (projection). */
    @Transactional
    public HandleResult handleChoreography(UUID eventId, UUID transferId, SagaMessageType type, String reason) {
        Optional<Transfer> found = transfers.lockById(transferId);
        if (found.isEmpty() || found.get().getSagaVersion() != SagaVersion.CHOREOGRAPHY) {
            log.warn("Choreography event {} ({}) refers to unknown v2 transfer {}", eventId, type, transferId);
            return HandleResult.UNKNOWN_TRANSFER;
        }
        if (!processed.markProcessed(CHOREOGRAPHY_CONSUMER, eventId)) {
            return HandleResult.DUPLICATE;
        }
        return choreography.project(found.get(), type, reason);
    }

    /**
     * Manual resolution of a transfer in ACTION_REQUIRED (by an operator, after checking the account side).
     * A new command round (new commandIds), an audit row and the transition: COMPLETE -> CREDITING, ROLLBACK -> COMPENSATING.
     */
    @Transactional
    public Transfer resolve(UUID transferId, TransferResolution.Action action, String comment, UUID operatorId) {
        Transfer t = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (t.getStatus() != TransferStatus.ACTION_REQUIRED) {
            throw new ConflictException("Transfer is in status " + t.getStatus()
                    + "; manual resolution is possible only in ACTION_REQUIRED");
        }
        if (t.getSagaVersion() == SagaVersion.CHOREOGRAPHY) {
            // choreography has no coordinator to repeat steps: only manual reconciliation and correction
            throw new ConflictException("Manual resolution is not available for v2 (choreography) transfers");
        }
        SagaMessageType type = action == TransferResolution.Action.COMPLETE
                ? SagaMessageType.MANUAL_COMPLETE : SagaMessageType.MANUAL_ROLLBACK;
        resolutions.save(new TransferResolution(t.getId(), action, operatorId, comment, t.getReason(), Instant.now()));
        audit.info("Transfer {} {} by {} (was {}): {}", t.getId(), action, operatorId, t.getReason(), comment);
        t.startNewCommandRound();
        if (t.getSagaVersion() == SagaVersion.PARALLEL) {
            rass.operator(t, type, null);
        } else {
            transition(t, SagaTransitions.next(t.getStatus(), type).orElseThrow(), type.name());
        }
        return t;
    }

    @Transactional(readOnly = true)
    public List<TransferResolution> resolutions(UUID transferId) {
        return resolutions.findByTransferIdOrderById(transferId);
    }

    /**
     * Timeout scanner: a participant did not reply in time. The command is re-sent first (idempotent by commandId); once the
     * attempts are exhausted it escalates by the rules of {@link #escalate}.
     * @return number of transfers handled
     */
    @Transactional
    public int retryDueTransfers() {
        List<Transfer> due = transfers.lockDueForRetry(Instant.now(), props.scanBatchSize());
        for (Transfer t : due) {
            switch (t.getSagaVersion()) {
                case CHOREOGRAPHY -> choreography.stall(t);
                case PARALLEL -> rass.retryOrEscalate(t, props.maxAttempts(), backoff(t.getAttempts() + 1));
                default -> retryOrEscalate(t);
            }
        }
        return due.size();
    }

    private void retryOrEscalate(Transfer t) {
        if (t.getAttempts() < props.maxAttempts()) {
            int attempt = t.getAttempts() + 1;
            Instant now = Instant.now();
            t.scheduleRetry(now, now.plus(backoff(attempt)));
            messenger.sendCommandFor(t, attempt);
            log.warn("No reply for transfer {} in status {}: command re-sent (attempt {}/{})",
                    t.getId(), t.getStatus(), attempt, props.maxAttempts());
        } else {
            escalate(t);
        }
    }

    /**
     * What to do when there is still no reply after the retries. Rule: roll back automatically only what is safe to roll
     * back; when the outcome is unknown, do not guess, hand the transfer to an operator.
     */
    private void escalate(Transfer t) {
        log.error("Transfer {} stuck in {} after {} attempts", t.getId(), t.getStatus(), t.getAttempts());
        switch (t.getStatus()) {
            // Fraud check unavailable: fallback policy "manual review" (NFR-05); no money has moved yet.
            case FRAUD_CHECK -> transition(t, TransferStatus.MANUAL_REVIEW, "FRAUD_UNAVAILABLE");
            // The reservation may have succeeded with the reply lost: release it (ReleaseFunds is idempotent).
            case RESERVING -> transition(t, TransferStatus.COMPENSATING, "RESERVE_TIMEOUT");
            // Credit / debit / release: the participant's state is unknown.
            // A rollback could double the money, so the saga stops here and goes to reconciliation.
            case CREDITING, COMPLETING, COMPENSATING ->
                    transition(t, TransferStatus.ACTION_REQUIRED, t.getStatus().name() + "_UNCONFIRMED");
            default -> { }
        }
    }

    private void transition(Transfer t, TransferStatus to, String reason) {
        recorder.move(t, to, reason, to.isWaitingForParticipant() ? Instant.now().plus(backlog.stepTimeout()) : null);
        messenger.sendCommandFor(t, 0);
    }

    static String effectiveReason(Transfer t, SagaMessageType type, TransferStatus to, String reason) {
        if (to == TransferStatus.ACTION_REQUIRED) {
            // the operator sees both what failed and why: DEBIT_FAILED:NO_RESERVATION
            return reason == null || reason.isBlank() ? type.name() : type.name() + ":" + reason;
        }
        if (reason != null && !reason.isBlank()) {
            return reason;
        }
        return switch (to) {
            case FAILED -> t.getReason(); // the failure reason saved when entering COMPENSATING
            case REJECTED, COMPENSATING, MANUAL_REVIEW -> type.name();
            default -> null;
        };
    }

    /** Exponential backoff between retries: stepTimeout * 2^attempt, capped at maxBackoff. */
    private Duration backoff(int attempt) {
        Duration d = backlog.stepTimeout().multipliedBy(1L << Math.min(attempt, 16));
        return d.compareTo(props.maxBackoff()) > 0 ? props.maxBackoff() : d;
    }
}
