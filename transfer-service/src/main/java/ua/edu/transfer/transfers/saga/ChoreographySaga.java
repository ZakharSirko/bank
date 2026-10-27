package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Instant;
import java.util.Optional;

/**
 * v2, choreography. transfer-service steers nothing: it publishes TransferRequested and then only projects the transfer
 * status from participant events (read model): FraudApproved -> RESERVING, FundsReserved -> CREDITING, Credited ->
 * COMPLETING, Debited -> COMPLETED, CreditFailed -> COMPENSATING, FundsReleased -> FAILED, and so on (the state machine
 * of v1, used as a projection instead of a plan). Each participant takes the next step itself, reacting to the previous one.
 * <p>
 * Deliberately absent: retries and timeout compensations, since nobody could start them. There is only a watchdog: a
 * transfer without events for longer than choreography-stall-timeout is marked ACTION_REQUIRED (STALLED_IN_&lt;state&gt;).
 * Kafka events are durable, so when the participant recovers, the projection moves on even from that state.
 */
@Component
public class ChoreographySaga {

    private static final Logger log = LoggerFactory.getLogger(ChoreographySaga.class);
    static final String STALLED = "STALLED_IN_";

    private final SagaRecorder recorder;
    private final SagaMessenger messenger;
    private final SagaProperties props;

    public ChoreographySaga(SagaRecorder recorder, SagaMessenger messenger, SagaProperties props) {
        this.recorder = recorder;
        this.messenger = messenger;
        this.props = props;
    }

    void start(Transfer t) {
        messenger.publishCreated(t);
        messenger.publishChoreography(t, ChoreographyEvent.TRANSFER_REQUESTED, null);
    }

    /** Projects a participant event onto the transfer status. */
    HandleResult project(Transfer t, SagaMessageType type, String reason) {
        TransferStatus base = stalledFrom(t).orElse(t.getStatus());
        Optional<TransferStatus> next = SagaTransitions.next(base, type);
        if (next.isEmpty()) {
            log.info("Event {} ignored for transfer {} [v2]: not expected in status {}", type, t.getId(), t.getStatus());
            return HandleResult.IGNORED;
        }
        recorder.move(t, next.get(), TransferSagaService.effectiveReason(t, type, next.get(), reason), deadline(next.get()));
        return HandleResult.APPLIED;
    }

    /**
     * Operator decision: an event for the participants (ReviewApproved starts the reservation in account-service) and the new status.
     */
    void review(Transfer t, SagaMessageType type, String comment) {
        TransferStatus next = SagaTransitions.next(t.getStatus(), type).orElseThrow();
        recorder.move(t, next, TransferSagaService.effectiveReason(t, type, next, comment), deadline(next));
        messenger.publishChoreography(t, type == SagaMessageType.REVIEW_APPROVED
                ? ChoreographyEvent.REVIEW_APPROVED : ChoreographyEvent.REVIEW_REJECTED, comment);
    }

    /** Watchdog: no events for too long. Only marks the transfer for an operator; it does not steer any step. */
    void stall(Transfer t) {
        log.warn("Transfer {} [v2] has had no events in {} for {}", t.getId(), t.getStatus(), props.choreographyStallTimeout());
        recorder.move(t, TransferStatus.ACTION_REQUIRED, STALLED + t.getStatus().name(), null);
    }

    private Instant deadline(TransferStatus status) {
        return status.isWaitingForParticipant() ? Instant.now().plus(props.choreographyStallTimeout()) : null;
    }

    private static Optional<TransferStatus> stalledFrom(Transfer t) {
        if (t.getStatus() == TransferStatus.ACTION_REQUIRED && t.getReason() != null && t.getReason().startsWith(STALLED)) {
            return Optional.of(TransferStatus.valueOf(t.getReason().substring(STALLED.length())));
        }
        return Optional.empty();
    }
}
