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
 * v2 - хореографія. transfer-service нічим не керує: публікує TransferRequested і далі лише будує статус переказу
 * з подій учасників (read-model): FraudApproved -> RESERVING, FundsReserved -> CREDITING, Credited -> COMPLETING,
 * Debited -> COMPLETED, CreditFailed -> COMPENSATING, FundsReleased -> FAILED тощо (та сама машина станів, що й у v1,
 * але як проєкція, а не як план дій). Наступний крок робить сам учасник, реагуючи на подію попереднього.
 * <p>
 * Чого тут свідомо немає: повторів і компенсацій за таймаутом - їх нікому ініціювати. Є лише watchdog: якщо переказ
 * довше choreography-stall-timeout не отримує подій, він позначається ACTION_REQUIRED (STALLED_IN_&lt;стан&gt;). Події
 * в Kafka довговічні, тож коли учасник відновиться, проєкція продовжить рух і з цього стану.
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

    /** Проєкція події учасника на статус переказу. */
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

    /** Рішення оператора: подія для учасників (ReviewApproved запускає резерв в account-service) і новий статус. */
    void review(Transfer t, SagaMessageType type, String comment) {
        TransferStatus next = SagaTransitions.next(t.getStatus(), type).orElseThrow();
        recorder.move(t, next, TransferSagaService.effectiveReason(t, type, next, comment), deadline(next));
        messenger.publishChoreography(t, type == SagaMessageType.REVIEW_APPROVED
                ? ChoreographyEvent.REVIEW_APPROVED : ChoreographyEvent.REVIEW_REJECTED, comment);
    }

    /** Watchdog: подій немає надто довго - лише позначка для оператора, без керування кроками. */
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
