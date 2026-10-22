package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.Optional;

import static ua.edu.transfer.transfers.domain.TransferStatus.*;

/**
 * Єдине місце, де описано машину станів саги. Чиста функція без залежностей: легко тестується
 * і напряму відповідає UML State Machine. Усе, чого тут немає, ігнорується (дублікати, запізнілі відповіді).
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
            case COMPLETING -> message == SagaMessageType.DEBITED ? COMPLETED : null;
            case COMPENSATING -> message == SagaMessageType.FUNDS_RELEASED ? FAILED : null;
            default -> null; // COMPLETED, REJECTED, FAILED, ACTION_REQUIRED: кінцеві стани
        };
        return Optional.ofNullable(result);
    }
}
