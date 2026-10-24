package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;
import ua.edu.transfer.transfers.domain.TransferResolution;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.ReviewDecision;
import ua.edu.transfer.transfers.exception.ConflictException;
import ua.edu.transfer.transfers.exception.TransferNotFoundException;
import ua.edu.transfer.transfers.repository.TransferHistoryRepository;
import ua.edu.transfer.transfers.repository.TransferRepository;
import ua.edu.transfer.transfers.repository.TransferResolutionRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Оркестратор саги переказу.
 * <ul>
 *   <li>Кожен метод - одна транзакція: зміна стану, запис в історію, запис у outbox і (для відповідей)
 *       відмітка "повідомлення оброблено" фіксуються разом.</li>
 *   <li>Переказ блокується (SELECT ... FOR UPDATE), тому відповіді, дублікати й сканер таймаутів
 *       для одного переказу виконуються послідовно.</li>
 * </ul>
 */
@Service
public class TransferSagaService {

    private static final Logger log = LoggerFactory.getLogger(TransferSagaService.class);
    private static final Logger audit = LoggerFactory.getLogger("transfer.audit");
    static final String CONSUMER = "transfer-saga";

    private final TransferRepository transfers;
    private final TransferHistoryRepository history;
    private final ProcessedMessageStore processed;
    private final SagaMessenger messenger;
    private final SagaProperties props;
    private final SagaMetrics metrics;
    private final TransferResolutionRepository resolutions;

    public TransferSagaService(TransferRepository transfers, TransferHistoryRepository history,
                               ProcessedMessageStore processed, SagaMessenger messenger, SagaProperties props,
                               SagaMetrics metrics, TransferResolutionRepository resolutions) {
        this.transfers = transfers;
        this.history = history;
        this.processed = processed;
        this.messenger = messenger;
        this.props = props;
        this.metrics = metrics;
        this.resolutions = resolutions;
    }

    /** Обробка відповіді учасника (з Kafka). Безпечна до повторної доставки й до запізнілих відповідей. */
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

        Optional<TransferStatus> next = SagaTransitions.next(t.getStatus(), type);
        if (next.isEmpty()) {
            log.info("Message {} ignored for transfer {}: not expected in status {}", type, transferId, t.getStatus());
            return HandleResult.IGNORED;
        }
        transition(t, next.get(), effectiveReason(t, type, next.get(), reason));
        return HandleResult.APPLIED;
    }

    /** Рішення оператора для переказу в MANUAL_REVIEW. */
    @Transactional
    public Transfer review(UUID transferId, ReviewDecision decision, String comment) {
        Transfer t = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (t.getStatus() != TransferStatus.MANUAL_REVIEW) {
            throw new ConflictException("Transfer is in status " + t.getStatus()
                    + "; review is possible only in MANUAL_REVIEW");
        }
        SagaMessageType type = decision == ReviewDecision.APPROVE
                ? SagaMessageType.REVIEW_APPROVED : SagaMessageType.REVIEW_REJECTED;
        TransferStatus next = SagaTransitions.next(t.getStatus(), type).orElseThrow();
        transition(t, next, effectiveReason(t, type, next, comment));
        return t;
    }

    /**
     * Ручне розв'язання переказу в ACTION_REQUIRED (оператор після звірки стану на боці рахунків).
     * Новий раунд команд (нові commandId), запис аудиту і перехід: COMPLETE -> CREDITING, ROLLBACK -> COMPENSATING.
     */
    @Transactional
    public Transfer resolve(UUID transferId, TransferResolution.Action action, String comment, UUID operatorId) {
        Transfer t = transfers.lockById(transferId).orElseThrow(() -> new TransferNotFoundException(transferId));
        if (t.getStatus() != TransferStatus.ACTION_REQUIRED) {
            throw new ConflictException("Transfer is in status " + t.getStatus()
                    + "; manual resolution is possible only in ACTION_REQUIRED");
        }
        SagaMessageType type = action == TransferResolution.Action.COMPLETE
                ? SagaMessageType.MANUAL_COMPLETE : SagaMessageType.MANUAL_ROLLBACK;
        TransferStatus next = SagaTransitions.next(t.getStatus(), type).orElseThrow();
        resolutions.save(new TransferResolution(t.getId(), action, operatorId, comment, t.getReason(), Instant.now()));
        audit.info("Transfer {} {} by {} (was {}): {}", t.getId(), action, operatorId, t.getReason(), comment);
        t.startNewCommandRound();
        transition(t, next, type.name());
        return t;
    }

    @Transactional(readOnly = true)
    public List<TransferResolution> resolutions(UUID transferId) {
        return resolutions.findByTransferIdOrderById(transferId);
    }

    /**
     * Сканер таймаутів: учасник не відповів вчасно. Спершу повторюємо команду (вона ідемпотентна за commandId),
     * після вичерпання спроб ескалюємо за правилами {@link #escalate}.
     * @return скільки переказів оброблено
     */
    @Transactional
    public int retryDueTransfers() {
        List<Transfer> due = transfers.lockDueForRetry(Instant.now(), props.scanBatchSize());
        due.forEach(this::retryOrEscalate);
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
     * Що робити, коли відповіді немає навіть після повторів. Правило: автоматично відкочуємо лише те,
     * що безпечно відкотити; коли результат невідомий, не вгадуємо, а віддаємо оператору.
     */
    private void escalate(Transfer t) {
        log.error("Transfer {} stuck in {} after {} attempts", t.getId(), t.getStatus(), t.getAttempts());
        switch (t.getStatus()) {
            // Антифрод недоступний: fallback-політика "на ручну перевірку" (NFR-05), гроші ще не чіпали.
            case FRAUD_CHECK -> transition(t, TransferStatus.MANUAL_REVIEW, "FRAUD_UNAVAILABLE");
            // Резерв міг пройти, а відповідь загубилась: знімаємо резерв (ReleaseFunds ідемпотентна).
            case RESERVING -> transition(t, TransferStatus.COMPENSATING, "RESERVE_TIMEOUT");
            // Зарахування / фіналізація / зняття резерву: стан на боці учасника невідомий.
            // Відкат може задвоїти гроші, тому саму сагу зупиняємо й віддаємо на звірку.
            case CREDITING, COMPLETING, COMPENSATING ->
                    transition(t, TransferStatus.ACTION_REQUIRED, t.getStatus().name() + "_UNCONFIRMED");
            default -> { }
        }
    }

    private void transition(Transfer t, TransferStatus to, String reason) {
        TransferStatus from = t.getStatus();
        Instant now = Instant.now();
        t.moveTo(to, reason, now, to.isWaitingForParticipant() ? now.plus(props.stepTimeout()) : null);
        history.save(new TransferHistory(t.getId(), from, to, t.getReason(), now));
        messenger.sendCommandFor(t, 0);
        messenger.publishOutcome(t);
        metrics.transition(from, to, t.getCreatedAt(), now);
        log.info("Transfer {}: {} -> {} ({})", t.getId(), from, to, t.getReason());
    }

    private static String effectiveReason(Transfer t, SagaMessageType type, TransferStatus to, String reason) {
        if (to == TransferStatus.ACTION_REQUIRED) {
            // оператору видно і що не вдалося, і чому: DEBIT_FAILED:NO_RESERVATION
            return reason == null || reason.isBlank() ? type.name() : type.name() + ":" + reason;
        }
        if (reason != null && !reason.isBlank()) {
            return reason;
        }
        return switch (to) {
            case FAILED -> t.getReason(); // причина збою, збережена при переході в COMPENSATING
            case REJECTED, COMPENSATING, MANUAL_REVIEW -> type.name();
            default -> null;
        };
    }

    /** Експоненційна пауза між повторами: stepTimeout * 2^attempt, але не більше maxBackoff. */
    private Duration backoff(int attempt) {
        Duration d = props.stepTimeout().multipliedBy(1L << Math.min(attempt, 16));
        return d.compareTo(props.maxBackoff()) > 0 ? props.maxBackoff() : d;
    }
}
