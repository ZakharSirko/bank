package ua.edu.transfer.transfers.saga;

import java.util.Arrays;
import java.util.Optional;

/** Повідомлення, що рухають сагу. REVIEW_* і MANUAL_* приходять лише від оператора через REST, не з Kafka. */
public enum SagaMessageType {
    FRAUD_APPROVED("FraudApproved", true),
    FRAUD_REVIEW("FraudReview", true),
    FRAUD_REJECTED("FraudRejected", true),
    FUNDS_RESERVED("FundsReserved", true),
    RESERVE_FAILED("ReserveFailed", true),
    CREDITED("Credited", true),
    CREDIT_FAILED("CreditFailed", true),
    DEBITED("Debited", true),
    DEBIT_FAILED("DebitFailed", true),
    FUNDS_RELEASED("FundsReleased", true),
    RELEASE_FAILED("ReleaseFailed", true),
    SETTLED("Settled", true),
    SETTLE_FAILED("SettleFailed", true),
    REVIEW_APPROVED("ReviewApproved", false),
    REVIEW_REJECTED("ReviewRejected", false),
    // ручне розв'язання ACTION_REQUIRED оператором (лише через REST, як і REVIEW_*)
    MANUAL_COMPLETE("ManualComplete", false),
    MANUAL_ROLLBACK("ManualRollback", false);

    private final String wireName;
    private final boolean fromParticipant;

    SagaMessageType(String wireName, boolean fromParticipant) {
        this.wireName = wireName;
        this.fromParticipant = fromParticipant;
    }

    /**
     * Розпізнає лише типи, які мають право приходити з Kafka. Рішення оператора (REVIEW_*) тут
     * навмисно не розпізнаються: інакше будь-хто, хто пише в топік, обійшов би ручну перевірку.
     */
    public static Optional<SagaMessageType> fromParticipantWire(String wireName) {
        return Arrays.stream(values())
                .filter(t -> t.fromParticipant && t.wireName.equals(wireName))
                .findFirst();
    }
}
