package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.List;
import java.util.Optional;

import static ua.edu.transfer.transfers.domain.TransferStatus.*;

/**
 * v3 (RASS) state machine for both modes. A pure function: (state, fraud outcome, reserve outcome) + message -> new
 * state, outcomes and commands. The state may stay the same (SCREENING waits for the second step).
 * <pre>
 *  SPECULATIVE:   SCREENING (CheckFraud || ReserveFunds) - both OK -> SETTLING (SettleTransfer) -> COMPLETED
 *                     | fraud REJECT/REVIEW after the reservation -> COMPENSATING / MANUAL_REVIEW (reservation held)
 *                     + reservation failed -> REJECTED (the fraud decision no longer matters)
 *  CONSERVATIVE:  FRAUD_CHECK -> RESERVING -> SETTLING -> COMPLETED   (never a wasted reservation)
 * </pre>
 */
final class RassTransitions {

    static final String APPROVED = "APPROVED";
    static final String REVIEW = "REVIEW";
    static final String REJECTED_OUTCOME = "REJECTED";
    static final String RESERVED = "RESERVED";
    static final String FAILED_OUTCOME = "FAILED";

    record State(TransferStatus status, String fraud, String funds) {
    }

    /**
     * @param reason     the new reason (null clears it) when keepReason is false
     * @param wasted     the speculative reservation turned out wasted (compensated because of the fraud check)
     */
    record Step(TransferStatus status, String fraud, String funds, List<SagaCommand> commands,
                String reason, boolean keepReason, boolean wasted) {

        static Step to(TransferStatus status, String fraud, String funds, String reason, SagaCommand... commands) {
            return new Step(status, fraud, funds, List.of(commands), reason, false, false);
        }

        Step keepingReason() {
            return new Step(status, fraud, funds, commands, null, true, wasted);
        }

        Step asWasted() {
            return new Step(status, fraud, funds, commands, reason, keepReason, true);
        }
    }

    private RassTransitions() {
    }

    static Optional<Step> next(State s, SagaMessageType m, String reason) {
        String f = s.fraud();
        String r = s.funds();
        Step step = switch (s.status()) {
            case SCREENING -> switch (m) {
                case FRAUD_APPROVED -> RESERVED.equals(r)
                        ? Step.to(SETTLING, APPROVED, r, null, SagaCommand.SETTLE_TRANSFER)
                        : Step.to(SCREENING, APPROVED, r, null).keepingReason();
                case FRAUD_REVIEW -> RESERVED.equals(r)
                        ? Step.to(MANUAL_REVIEW, REVIEW, r, reason)
                        : Step.to(SCREENING, REVIEW, r, reason);
                case FRAUD_REJECTED -> RESERVED.equals(r)
                        ? Step.to(COMPENSATING, REJECTED_OUTCOME, r, reason, SagaCommand.RELEASE_FUNDS).asWasted()
                        : Step.to(SCREENING, REJECTED_OUTCOME, r, reason);
                case FUNDS_RESERVED -> {
                    if (APPROVED.equals(f)) {
                        yield Step.to(SETTLING, f, RESERVED, null, SagaCommand.SETTLE_TRANSFER);
                    } else if (REVIEW.equals(f)) {
                        yield Step.to(MANUAL_REVIEW, f, RESERVED, null).keepingReason();
                    } else if (REJECTED_OUTCOME.equals(f)) {
                        yield Step.to(COMPENSATING, f, RESERVED, null, SagaCommand.RELEASE_FUNDS).keepingReason().asWasted();
                    }
                    yield Step.to(SCREENING, f, RESERVED, null).keepingReason();
                }
                case RESERVE_FAILED -> Step.to(REJECTED, f, FAILED_OUTCOME, reason);
                default -> null;
            };
            case FRAUD_CHECK -> switch (m) {
                case FRAUD_APPROVED -> Step.to(RESERVING, APPROVED, r, null, SagaCommand.RESERVE_FUNDS);
                case FRAUD_REVIEW -> Step.to(MANUAL_REVIEW, REVIEW, r, reason);
                case FRAUD_REJECTED -> Step.to(REJECTED, REJECTED_OUTCOME, r, reason);
                default -> null;
            };
            case RESERVING -> switch (m) {
                case FUNDS_RESERVED -> Step.to(SETTLING, f, RESERVED, null, SagaCommand.SETTLE_TRANSFER);
                case RESERVE_FAILED -> Step.to(REJECTED, f, FAILED_OUTCOME, reason);
                default -> null;
            };
            case SETTLING -> switch (m) {
                case SETTLED -> Step.to(COMPLETED, f, r, null);
                case SETTLE_FAILED -> Step.to(COMPENSATING, f, r, reason, SagaCommand.RELEASE_FUNDS);
                default -> null;
            };
            case COMPENSATING -> switch (m) {
                case FUNDS_RELEASED -> Step.to(REJECTED_OUTCOME.equals(f) ? REJECTED : FAILED, f, r, null).keepingReason();
                case RELEASE_FAILED -> Step.to(ACTION_REQUIRED, f, r, "RELEASE_FAILED:" + reason);
                default -> null;
            };
            case MANUAL_REVIEW -> switch (m) {
                case REVIEW_APPROVED -> RESERVED.equals(r)
                        ? Step.to(SETTLING, APPROVED, r, null, SagaCommand.SETTLE_TRANSFER)
                        : Step.to(RESERVING, APPROVED, r, null, SagaCommand.RESERVE_FUNDS);
                case REVIEW_REJECTED -> RESERVED.equals(r)
                        ? Step.to(COMPENSATING, REJECTED_OUTCOME, r, reason, SagaCommand.RELEASE_FUNDS).asWasted()
                        : Step.to(REJECTED, REJECTED_OUTCOME, r, reason);
                default -> null;
            };
            case ACTION_REQUIRED -> switch (m) {
                case MANUAL_COMPLETE -> Step.to(SETTLING, f, r, "MANUAL_COMPLETE", SagaCommand.SETTLE_TRANSFER);
                case MANUAL_ROLLBACK -> Step.to(COMPENSATING, f, r, "MANUAL_ROLLBACK", SagaCommand.RELEASE_FUNDS);
                default -> null;
            };
            default -> null; // COMPLETED, REJECTED, FAILED
        };
        return Optional.ofNullable(step);
    }
}
