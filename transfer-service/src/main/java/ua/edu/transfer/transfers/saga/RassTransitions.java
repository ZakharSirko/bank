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

    static Optional<Step> next(State state, SagaMessageType message, String reason) {
        String fraud = state.fraud();
        String funds = state.funds();
        Step step = switch (state.status()) {
            case SCREENING -> switch (message) {
                case FRAUD_APPROVED -> RESERVED.equals(funds)
                        ? Step.to(SETTLING, APPROVED, funds, null, SagaCommand.SETTLE_TRANSFER)
                        : Step.to(SCREENING, APPROVED, funds, null).keepingReason();
                case FRAUD_REVIEW -> RESERVED.equals(funds)
                        ? Step.to(MANUAL_REVIEW, REVIEW, funds, reason)
                        : Step.to(SCREENING, REVIEW, funds, reason);
                case FRAUD_REJECTED -> RESERVED.equals(funds)
                        ? Step.to(COMPENSATING, REJECTED_OUTCOME, funds, reason, SagaCommand.RELEASE_FUNDS).asWasted()
                        : Step.to(SCREENING, REJECTED_OUTCOME, funds, reason);
                case FUNDS_RESERVED -> {
                    if (APPROVED.equals(fraud)) {
                        yield Step.to(SETTLING, fraud, RESERVED, null, SagaCommand.SETTLE_TRANSFER);
                    } else if (REVIEW.equals(fraud)) {
                        yield Step.to(MANUAL_REVIEW, fraud, RESERVED, null).keepingReason();
                    } else if (REJECTED_OUTCOME.equals(fraud)) {
                        yield Step.to(COMPENSATING, fraud, RESERVED, null, SagaCommand.RELEASE_FUNDS).keepingReason().asWasted();
                    }
                    yield Step.to(SCREENING, fraud, RESERVED, null).keepingReason();
                }
                case RESERVE_FAILED -> Step.to(REJECTED, fraud, FAILED_OUTCOME, reason);
                default -> null;
            };
            case FRAUD_CHECK -> switch (message) {
                case FRAUD_APPROVED -> Step.to(RESERVING, APPROVED, funds, null, SagaCommand.RESERVE_FUNDS);
                case FRAUD_REVIEW -> Step.to(MANUAL_REVIEW, REVIEW, funds, reason);
                case FRAUD_REJECTED -> Step.to(REJECTED, REJECTED_OUTCOME, funds, reason);
                default -> null;
            };
            case RESERVING -> switch (message) {
                case FUNDS_RESERVED -> Step.to(SETTLING, fraud, RESERVED, null, SagaCommand.SETTLE_TRANSFER);
                case RESERVE_FAILED -> Step.to(REJECTED, fraud, FAILED_OUTCOME, reason);
                default -> null;
            };
            case SETTLING -> switch (message) {
                case SETTLED -> Step.to(COMPLETED, fraud, funds, null);
                case SETTLE_FAILED -> Step.to(COMPENSATING, fraud, funds, reason, SagaCommand.RELEASE_FUNDS);
                default -> null;
            };
            case COMPENSATING -> switch (message) {
                case FUNDS_RELEASED -> Step.to(REJECTED_OUTCOME.equals(fraud) ? REJECTED : FAILED, fraud, funds, null).keepingReason();
                case RELEASE_FAILED -> Step.to(ACTION_REQUIRED, fraud, funds, "RELEASE_FAILED:" + reason);
                default -> null;
            };
            case MANUAL_REVIEW -> switch (message) {
                case REVIEW_APPROVED -> RESERVED.equals(funds)
                        ? Step.to(SETTLING, APPROVED, funds, null, SagaCommand.SETTLE_TRANSFER)
                        : Step.to(RESERVING, APPROVED, funds, null, SagaCommand.RESERVE_FUNDS);
                case REVIEW_REJECTED -> RESERVED.equals(funds)
                        ? Step.to(COMPENSATING, REJECTED_OUTCOME, funds, reason, SagaCommand.RELEASE_FUNDS).asWasted()
                        : Step.to(REJECTED, REJECTED_OUTCOME, funds, reason);
                default -> null;
            };
            case ACTION_REQUIRED -> switch (message) {
                case MANUAL_COMPLETE -> Step.to(SETTLING, fraud, funds, "MANUAL_COMPLETE", SagaCommand.SETTLE_TRANSFER);
                case MANUAL_ROLLBACK -> Step.to(COMPENSATING, fraud, funds, "MANUAL_ROLLBACK", SagaCommand.RELEASE_FUNDS);
                default -> null;
            };
            default -> null; // COMPLETED, REJECTED, FAILED
        };
        return Optional.ofNullable(step);
    }
}
