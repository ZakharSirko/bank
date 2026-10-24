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
            // Відмова списати / зняти резерв означає суперечливий стан у учасника (гроші отримувачу вже
            // зараховано або вже списано): автоматично не виправити, лише звірка оператором.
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
            // Ручне розв'язання після звірки. Обидва шляхи йдуть через ідемпотентні команди учасника з його
            // запобіжниками: COMPLETE - знову зарахування (повторне не задвоїть) і списання; ROLLBACK - зняття
            // резерву (відмовить, якщо отримувачу вже зараховано). Суперечність знову дасть ACTION_REQUIRED.
            case ACTION_REQUIRED -> switch (message) {
                case MANUAL_COMPLETE -> CREDITING;
                case MANUAL_ROLLBACK -> COMPENSATING;
                default -> null;
            };
            default -> null; // COMPLETED, REJECTED, FAILED: кінцеві стани
        };
        return Optional.ofNullable(result);
    }
}
