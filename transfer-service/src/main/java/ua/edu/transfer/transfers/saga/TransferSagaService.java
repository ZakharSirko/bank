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
    /** Replies with a causationId are accepted by the saga state (app.saga.causation-dedup). */
    private final boolean causationDedup;

    @org.springframework.beans.factory.annotation.Autowired
    public TransferSagaService(TransferRepository transfers, ProcessedMessageStore processed, SagaMessenger messenger,
                               SagaRecorder recorder, SagaProperties props, TransferResolutionRepository resolutions,
                               ChoreographySaga choreography, RassSaga rass, SagaBacklog backlog,
                               @org.springframework.beans.factory.annotation.Value("${app.saga.causation-dedup:false}") boolean causationDedup) {
        this.transfers = transfers;
        this.causationDedup = causationDedup;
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
        return handle(messageId, transferId, type, reason, null);
    }

    /**
     * @param causationId the commandId the reply answers, or null. With app.saga.causation-dedup and a causationId the
     *                    reply is accepted only while the transfer waits for exactly that command (its current step and
     *                    command round): a duplicate, a late reply of an earlier step or round, a re-sent reply - all
     *                    answer a command no longer awaited - are dropped without a processed_messages row (the
     *                    transfer row lock serialises them). Without a causationId: processed_messages, as before.
     */
    @Transactional
    public HandleResult handle(UUID messageId, UUID transferId, SagaMessageType type, String reason, UUID causationId) {
        Optional<Transfer> found = transfers.lockById(transferId);
        if (found.isEmpty()) {
            log.warn("Message {} ({}) refers to unknown transfer {}", messageId, type, transferId);
            return HandleResult.UNKNOWN_TRANSFER;
        }
        Transfer transfer = found.get();

        if (causationDedup && causationId != null && type.transition()) {
            if (!awaited(transfer).contains(causationId)) {
                log.debug("Reply {} ({}) for transfer {} answers no awaited command: dropped", messageId, type, transferId);
                return HandleResult.DUPLICATE;
            }
        } else if (!processed.markProcessed(CONSUMER, messageId)) {
            log.debug("Duplicate message {} ({}) for transfer {} skipped", messageId, type, transferId);
            return HandleResult.DUPLICATE;
        }
        if (type == SagaMessageType.CREDIT_RETURNED) {
            // not a step: the status is not touched (COMPLETED stays COMPLETED), only the marker and the history
            return recorder.creditReturned(transfer, reason) ? HandleResult.APPLIED : HandleResult.DUPLICATE;
        }
        if (type == SagaMessageType.STEP_DELAYED) {
            // the step waits for a database that is down (account-service parked it): no escalation meanwhile
            Duration wait = transfer.getSagaVersion() == SagaVersion.CHOREOGRAPHY
                    ? props.choreographyStallTimeout() : backlog.stepTimeout();
            transfer.postponeRetry(Instant.now().plus(wait));
            log.debug("Transfer {}: step delayed ({}), deadline moved to {}", transferId, reason, transfer.getNextRetryAt());
            return HandleResult.APPLIED;
        }
        if (transfer.getSagaVersion() == SagaVersion.PARALLEL) {
            return rass.handle(transfer, type, reason);
        }
        if (transfer.getSagaVersion() == SagaVersion.CHOREOGRAPHY) {
            log.info("Reply {} ignored for transfer {}: v2 is driven by choreography events", type, transferId);
            return HandleResult.IGNORED;
        }

        Optional<TransferStatus> next = SagaTransitions.next(transfer.getStatus(), type);
        if (next.isEmpty()) {
            log.info("Message {} ignored for transfer {}: not expected in status {}", type, transferId, transfer.getStatus());
            return HandleResult.IGNORED;
        }
        transition(transfer, next.get(), effectiveReason(transfer, type, next.get(), reason));
        return HandleResult.APPLIED;
    }

    /** The commandIds the transfer waits for now: v3 its pending commands, v1 the command of its status; v2 none. */
    private static java.util.Set<UUID> awaited(Transfer transfer) {
        java.util.Set<UUID> ids = new java.util.HashSet<>();
        switch (transfer.getSagaVersion()) {
            case PARALLEL -> RassSaga.pendingCommands(transfer).forEach(command ->
                    ids.add(SagaMessenger.commandId(transfer, command)));
            case CHOREOGRAPHY -> { }
            default -> SagaCommand.forStatus(transfer.getStatus()).ifPresent(command ->
                    ids.add(SagaMessenger.commandId(transfer, command)));
        }
        return ids;
    }

    /** Operator decision for a transfer in MANUAL_REVIEW. */
    @Transactional
    public Transfer review(UUID transferId, ReviewDecision decision, String comment) {
        Transfer transfer = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (transfer.getStatus() != TransferStatus.MANUAL_REVIEW) {
            throw new ConflictException("Transfer is in status " + transfer.getStatus()
                    + "; review is possible only in MANUAL_REVIEW");
        }
        SagaMessageType type = decision == ReviewDecision.APPROVE
                ? SagaMessageType.REVIEW_APPROVED : SagaMessageType.REVIEW_REJECTED;
        switch (transfer.getSagaVersion()) {
            case CHOREOGRAPHY -> choreography.review(transfer, type, comment);
            case PARALLEL -> rass.operator(transfer, type, comment == null || comment.isBlank() ? type.name() : comment);
            default -> {
                TransferStatus next = SagaTransitions.next(transfer.getStatus(), type).orElseThrow();
                transition(transfer, next, effectiveReason(transfer, type, next, comment));
            }
        }
        return transfer;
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
        Transfer transfer = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (transfer.getStatus() != TransferStatus.ACTION_REQUIRED) {
            throw new ConflictException("Transfer is in status " + transfer.getStatus()
                    + "; manual resolution is possible only in ACTION_REQUIRED");
        }
        if (transfer.getSagaVersion() == SagaVersion.CHOREOGRAPHY && action != TransferResolution.Action.ROLLBACK) {
            // choreography has no coordinator to repeat steps forward; a rollback is one event (ReleaseRequested)
            throw new ConflictException("Only ROLLBACK is available for v2 (choreography) transfers");
        }
        SagaMessageType type = action == TransferResolution.Action.COMPLETE
                ? SagaMessageType.MANUAL_COMPLETE : SagaMessageType.MANUAL_ROLLBACK;
        resolutions.save(new TransferResolution(transfer.getId(), action, operatorId, comment, transfer.getReason(), Instant.now()));
        audit.info("Transfer {} {} by {} (was {}): {}", transfer.getId(), action, operatorId, transfer.getReason(), comment);
        transfer.startNewCommandRound();
        if (transfer.getSagaVersion() == SagaVersion.CHOREOGRAPHY) {
            choreography.rollback(transfer, comment);
        } else if (transfer.getSagaVersion() == SagaVersion.PARALLEL) {
            rass.operator(transfer, type, null);
        } else {
            transition(transfer, SagaTransitions.next(transfer.getStatus(), type).orElseThrow(), type.name());
        }
        return transfer;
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
        for (Transfer transfer : due) {
            switch (transfer.getSagaVersion()) {
                case CHOREOGRAPHY -> choreography.stall(transfer);
                case PARALLEL -> rass.retryOrEscalate(transfer, props.maxAttempts(), backoff(transfer.getAttempts() + 1));
                default -> retryOrEscalate(transfer);
            }
        }
        return due.size();
    }

    private void retryOrEscalate(Transfer transfer) {
        if (transfer.getAttempts() < props.maxAttempts()) {
            int attempt = transfer.getAttempts() + 1;
            Instant now = Instant.now();
            transfer.scheduleRetry(now, now.plus(backoff(attempt)));
            messenger.sendCommandFor(transfer, attempt);
            log.warn("No reply for transfer {} in status {}: command re-sent (attempt {}/{})",
                    transfer.getId(), transfer.getStatus(), attempt, props.maxAttempts());
        } else {
            escalate(transfer);
        }
    }

    /**
     * What to do when there is still no reply after the retries. Rule: roll back automatically only what is safe to roll
     * back; when the outcome is unknown, do not guess, hand the transfer to an operator.
     */
    private void escalate(Transfer transfer) {
        log.error("Transfer {} stuck in {} after {} attempts", transfer.getId(), transfer.getStatus(), transfer.getAttempts());
        switch (transfer.getStatus()) {
            // Fraud check unavailable: fallback policy "manual review" (NFR-05); no money has moved yet.
            case FRAUD_CHECK -> transition(transfer, TransferStatus.MANUAL_REVIEW, "FRAUD_UNAVAILABLE");
            // The reservation may have succeeded with the reply lost: release it (ReleaseFunds is idempotent).
            case RESERVING -> transition(transfer, TransferStatus.COMPENSATING, "RESERVE_TIMEOUT");
            // Credit / debit / release: the participant's state is unknown.
            // A rollback could double the money, so the saga stops here and goes to reconciliation.
            case CREDITING, COMPLETING, COMPENSATING ->
                    transition(transfer, TransferStatus.ACTION_REQUIRED, transfer.getStatus().name() + "_UNCONFIRMED");
            default -> { }
        }
    }

    private void transition(Transfer transfer, TransferStatus to, String reason) {
        recorder.move(transfer, to, reason, to.isWaitingForParticipant() ? Instant.now().plus(backlog.stepTimeout()) : null);
        messenger.sendCommandFor(transfer, 0);
    }

    static String effectiveReason(Transfer transfer, SagaMessageType type, TransferStatus to, String reason) {
        if (to == TransferStatus.ACTION_REQUIRED) {
            // the operator sees both what failed and why: DEBIT_FAILED:NO_RESERVATION
            return reason == null || reason.isBlank() ? type.name() : type.name() + ":" + reason;
        }
        if (reason != null && !reason.isBlank()) {
            return reason;
        }
        return switch (to) {
            case FAILED -> transfer.getReason(); // the failure reason saved when entering COMPENSATING
            case REJECTED, COMPENSATING, MANUAL_REVIEW -> type.name();
            default -> null;
        };
    }

    /** Exponential backoff between retries: stepTimeout * 2^attempt, capped at maxBackoff. */
    private Duration backoff(int attempt) {
        Duration delay = backlog.stepTimeout().multipliedBy(1L << Math.min(attempt, 16));
        return delay.compareTo(props.maxBackoff()) > 0 ? props.maxBackoff() : delay;
    }
}
