package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.Optional;

import static ua.edu.transfer.transfers.domain.TransferStatus.*;

/**
 * The single description of the saga state machine. A pure function without dependencies: easy to test and a direct
 * match of the UML state machine. Anything not listed here is ignored (duplicates, late replies).
 */
public final class SagaTransitions {

    private SagaTransitions() {
    }

    public static Optional<TransferStatus> next(TransferStatus current, SagaMessageType message) {
        TransferStatus result = switch (current) {
            case FRAUD_CHECK -> switch (message) {
                case FRAUD_APPROVED -> RESERVING;
                case FRAUD_REVIEW -> MANUAL_REVIEW;
                case FRAUD_REJECTED -> REJECTED;
                default -> null;
            };
            case MANUAL_REVIEW -> switch (message) {
                case REVIEW_APPROVED -> RESERVING;
                case REVIEW_REJECTED -> REJECTED;
                default -> null;
            };
            case RESERVING -> switch (message) {
                case FUNDS_RESERVED -> CREDITING;
                case RESERVE_FAILED -> REJECTED;
                default -> null;
            };
            case CREDITING -> switch (message) {
                case CREDITED -> COMPLETING;
                case CREDIT_FAILED -> COMPENSATING;
                default -> null;
            };
            // A refused debit or release means the participant's state contradicts the saga (the beneficiary is already
            // credited, or the money is already debited): no automatic fix, only operator reconciliation.
            case COMPLETING -> switch (message) {
                case DEBITED -> COMPLETED;
                case DEBIT_FAILED -> ACTION_REQUIRED;
                default -> null;
            };
            case COMPENSATING -> switch (message) {
                case FUNDS_RELEASED -> FAILED;
                case RELEASE_FAILED -> ACTION_REQUIRED;
                default -> null;
            };
            // Manual resolution after reconciliation. Both paths use the participant's idempotent commands and its
            // safeguards: COMPLETE credits again (a repeat does not double it) and debits; ROLLBACK releases the
            // reservation (refused if the beneficiary is already credited). A contradiction leads to ACTION_REQUIRED again.
            case ACTION_REQUIRED -> switch (message) {
                case MANUAL_COMPLETE -> CREDITING;
                case MANUAL_ROLLBACK -> COMPENSATING;
                default -> null;
            };
            default -> null; // COMPLETED, REJECTED, FAILED: terminal states
        };
        return Optional.ofNullable(result);
    }
}
