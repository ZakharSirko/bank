package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.RassProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.saga.rass.CostModel;
import ua.edu.transfer.transfers.saga.rass.ModePolicy;
import ua.edu.transfer.transfers.saga.rass.RiskEstimator;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

import static ua.edu.transfer.transfers.saga.RassTransitions.*;

/**
 * v3 - Risk-Adaptive Speculative Saga (RASS). Для кожного переказу в момент створення обирає режим:
 * SPECULATIVE (антифрод і резерв паралельно, потім атомарний розрахунок) або CONSERVATIVE (послідовно:
 * антифрод, резерв, розрахунок) - за онлайн-оцінкою ризику ({@link RiskEstimator}), виміряними витратами
 * ({@link CostModel}) і правилом {@link ModePolicy}. Після завершення результат переказу оновлює оцінку ризику.
 * Методи викликаються з транзакцій {@link TransferSagaService}.
 */
@Component
public class RassSaga {

    private static final Logger log = LoggerFactory.getLogger(RassSaga.class);

    private final SagaRecorder recorder;
    private final SagaMessenger messenger;
    private final SagaMetrics metrics;
    private final SagaBacklog backlog;
    private final RassProperties props;
    private final RiskEstimator risk;
    private final CostModel costs;
    private DoubleSupplier random = () -> ThreadLocalRandom.current().nextDouble();
    private Supplier<RandomGenerator> rng = ThreadLocalRandom::current;

    public RassSaga(SagaRecorder recorder, SagaMessenger messenger, SagaMetrics metrics, SagaBacklog backlog,
                    RassProperties props, RiskEstimator risk, CostModel costs) {
        this.recorder = recorder;
        this.messenger = messenger;
        this.metrics = metrics;
        this.backlog = backlog;
        this.props = props;
        this.risk = risk;
        this.costs = costs;
    }

    /** Для тестів: детермінований генератор (ε-дослідження). */
    void random(DoubleSupplier random) {
        this.random = random;
    }

    /** Для тестів: генератор із зерном (Thompson sampling). */
    void rng(RandomGenerator rng) {
        this.rng = () -> rng;
    }

    /** Рішення про режим для нового переказу (до збереження): режим, p̂, кошик і причина. */
    public Choice choose(BigDecimal amount, ua.edu.transfer.transfers.domain.CurrencyCode currency, boolean knownRecipient) {
        String bucket = risk.bucket(amount, currency, knownRecipient);
        double[] ab = risk.posterior(bucket);
        double p = ab[0] / (ab[0] + ab[1]);
        ModePolicy.Decision d = props.exploration() == RassProperties.Exploration.THOMPSON
                ? ModePolicy.decideThompson(props.mode(), ab[0], ab[1], costs.compensationCostMs(), costs.latencyGainMs(),
                        props.lambda(), rng.get())
                : ModePolicy.decide(props.mode(), p, costs.compensationCostMs(), costs.latencyGainMs(),
                        props.lambda(), props.epsilon(), random);
        metrics.decision(d.mode(), d.reason().startsWith("RULE") ? "rule"
                : d.reason().startsWith("THOMPSON") ? "thompson" : d.reason().toLowerCase());
        return new Choice(d.mode(), p, bucket, d.reason());
    }

    public record Choice(String mode, double risk, String bucket, String reason) {
        public TransferStatus initialStatus() {
            return ModePolicy.SPECULATIVE.equals(mode) ? TransferStatus.SCREENING : TransferStatus.FRAUD_CHECK;
        }
    }

    /** Перші команди: SPECULATIVE - CheckFraud і ReserveFunds одночасно, CONSERVATIVE - лише CheckFraud. */
    void start(Transfer t) {
        messenger.publishCreated(t);
        messenger.sendCommand(t, SagaCommand.CHECK_FRAUD, 0);
        if (t.getStatus() == TransferStatus.SCREENING) {
            messenger.sendCommand(t, SagaCommand.RESERVE_FUNDS, 0);
        }
        log.debug("Transfer {} [v3] mode={} p={} bucket={} ({})", t.getId(), t.getSagaMode(), t.getRiskEstimate(),
                t.getRiskBucket(), t.getDecisionReason());
    }

    HandleResult handle(Transfer t, SagaMessageType type, String reason) {
        TransferStatus before = t.getStatus();
        var step = next(new State(before, t.getFraudOutcome(), t.getFundsOutcome()), type, reason);
        if (step.isEmpty()) {
            log.info("Message {} ignored for transfer {} [v3]: not expected in status {}", type, t.getId(), before);
            return HandleResult.IGNORED;
        }
        if (isFraudDecision(type) && t.getFraudOutcome() == null) {
            costs.observeFraudLatency(Duration.between(t.getCreatedAt(), Instant.now()));
        }
        if (type == SagaMessageType.FUNDS_RESERVED && t.getFundsOutcome() == null) {
            // спекулятивно резерв стартує разом із переказом, послідовно - після рішення антифроду (вхід у RESERVING)
            Instant started = before == TransferStatus.SCREENING ? t.getCreatedAt() : t.getUpdatedAt();
            costs.observeReserveLatency(Duration.between(started, Instant.now()));
        }
        if (type == SagaMessageType.FUNDS_RELEASED) {
            costs.observeReleaseLatency(Duration.between(t.getUpdatedAt(), Instant.now()));
        }
        apply(t, step.get());
        return HandleResult.APPLIED;
    }

    private static boolean isFraudDecision(SagaMessageType type) {
        return type == SagaMessageType.FRAUD_APPROVED || type == SagaMessageType.FRAUD_REVIEW
                || type == SagaMessageType.FRAUD_REJECTED;
    }

    /** Рішення оператора (MANUAL_REVIEW) або ручне розв'язання (ACTION_REQUIRED). */
    void operator(Transfer t, SagaMessageType type, String reason) {
        apply(t, next(new State(t.getStatus(), t.getFraudOutcome(), t.getFundsOutcome()), type, reason).orElseThrow());
    }

    private void apply(Transfer t, Step step) {
        t.recordOutcomes(step.fraud(), step.funds());
        if (step.status() == t.getStatus()) {
            if (!step.keepReason()) {
                t.noteReason(step.reason());       // SCREENING: один крок відповів, чекаємо другого
            }
            return;
        }
        String reason = step.keepReason() ? t.getReason() : step.reason();
        recorder.move(t, step.status(), reason, nextRetryAt(t, step.status(), step.funds()));
        if (step.wasted()) {
            metrics.wastedReservation(t);
        }
        step.commands().forEach(c -> messenger.sendCommand(t, c, 0));
        observeRisk(t);
    }

    private Instant nextRetryAt(Transfer t, TransferStatus status, String funds) {
        Instant now = Instant.now();
        if (status.isWaitingForParticipant()) {
            return now.plus(backlog.stepTimeout());
        }
        // ручна перевірка зі спекулятивним резервом: кошти утримуються не довше review-hold-timeout
        return status == TransferStatus.MANUAL_REVIEW && RESERVED.equals(funds) ? now.plus(props.reviewHoldTimeout()) : null;
    }

    /** Результат переказу - спостереження для оцінки ризику (рівно один раз на переказ). */
    private void observeRisk(Transfer t) {
        if (t.getRiskBucket() == null) {
            return;
        }
        Boolean failure = null;
        if (REVIEW.equals(t.getFraudOutcome()) || REJECTED_OUTCOME.equals(t.getFraudOutcome())
                || FAILED_OUTCOME.equals(t.getFundsOutcome())) {
            failure = true;
        } else if (t.getStatus() == TransferStatus.COMPLETED) {
            failure = false;
        }
        if (failure != null && t.markRiskObserved()) {
            risk.observe(t.getRiskBucket(), failure);
        }
    }

    /** Сканер таймаутів: повтор команд поточного кроку, після вичерпання спроб - ескалація. */
    void retryOrEscalate(Transfer t, int maxAttempts, Duration backoff) {
        Instant now = Instant.now();
        if (t.getStatus() == TransferStatus.MANUAL_REVIEW) {
            // спекулятивний резерв на ручній перевірці: оператор не вирішив вчасно - звільняємо кошти клієнта
            apply(t, new Step(TransferStatus.COMPENSATING, REJECTED_OUTCOME, t.getFundsOutcome(),
                    List.of(SagaCommand.RELEASE_FUNDS), "REVIEW_TIMEOUT", false, true));
            return;
        }
        if (t.getAttempts() < maxAttempts) {
            t.scheduleRetry(now, now.plus(backoff));
            pendingCommands(t).forEach(c -> messenger.sendCommand(t, c, t.getAttempts()));
            log.warn("No reply for transfer {} [v3] in status {}: commands re-sent (attempt {}/{})",
                    t.getId(), t.getStatus(), t.getAttempts(), maxAttempts);
            return;
        }
        log.error("Transfer {} [v3] stuck in {} after {} attempts", t.getId(), t.getStatus(), t.getAttempts());
        switch (t.getStatus()) {
            case SCREENING -> {
                if (t.getFundsOutcome() == null) {      // резерв невідомий: знімаємо (ReleaseFunds ідемпотентна)
                    apply(t, new Step(TransferStatus.COMPENSATING, t.getFraudOutcome(), null,
                            List.of(SagaCommand.RELEASE_FUNDS), "RESERVE_TIMEOUT", false, false));
                } else {                                // резерв є, антифрод мовчить: ручна перевірка, кошти утримано
                    apply(t, new Step(TransferStatus.MANUAL_REVIEW, REVIEW, t.getFundsOutcome(), List.of(),
                            "FRAUD_UNAVAILABLE", false, false));
                }
            }
            case FRAUD_CHECK -> apply(t, new Step(TransferStatus.MANUAL_REVIEW, REVIEW, t.getFundsOutcome(), List.of(),
                    "FRAUD_UNAVAILABLE", false, false));
            case RESERVING -> apply(t, new Step(TransferStatus.COMPENSATING, t.getFraudOutcome(), t.getFundsOutcome(),
                    List.of(SagaCommand.RELEASE_FUNDS), "RESERVE_TIMEOUT", false, false));
            case SETTLING, COMPENSATING -> apply(t, new Step(TransferStatus.ACTION_REQUIRED, t.getFraudOutcome(),
                    t.getFundsOutcome(), List.of(), t.getStatus().name() + "_UNCONFIRMED", false, false));
            default -> { }
        }
    }

    private static List<SagaCommand> pendingCommands(Transfer t) {
        List<SagaCommand> commands = new ArrayList<>();
        switch (t.getStatus()) {
            case SCREENING -> {
                if (t.getFraudOutcome() == null) commands.add(SagaCommand.CHECK_FRAUD);
                if (t.getFundsOutcome() == null) commands.add(SagaCommand.RESERVE_FUNDS);
            }
            case FRAUD_CHECK -> commands.add(SagaCommand.CHECK_FRAUD);
            case RESERVING -> commands.add(SagaCommand.RESERVE_FUNDS);
            case SETTLING -> commands.add(SagaCommand.SETTLE_TRANSFER);
            case COMPENSATING -> commands.add(SagaCommand.RELEASE_FUNDS);
            default -> { }
        }
        return commands;
    }
}
