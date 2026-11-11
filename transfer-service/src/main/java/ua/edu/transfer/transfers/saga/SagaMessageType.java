package ua.edu.transfer.transfers.saga;

import java.util.Arrays;
import java.util.Optional;

/** Messages that drive the saga. REVIEW_* and MANUAL_* come only from an operator via REST, never from Kafka. */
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
    // a participant's step waits for its database (shard down): the step timeout moves back, no attempt is counted
    STEP_DELAYED("StepDelayed", true, false),
    // v3 asynchronous credit returned to the sender: recorded on the transfer, which stays COMPLETED
    CREDIT_RETURNED("CreditReturned", true, false),
    REVIEW_APPROVED("ReviewApproved", false),
    REVIEW_REJECTED("ReviewRejected", false),
    // manual resolution of ACTION_REQUIRED by an operator (REST only, like REVIEW_*)
    MANUAL_COMPLETE("ManualComplete", false),
    MANUAL_ROLLBACK("ManualRollback", false);

    private final String wireName;
    private final boolean fromParticipant;
    /** false: not a saga step - handled by TransferSagaService.handle without a state transition (STEP_DELAYED, CREDIT_RETURNED) */
    private final boolean transition;

    SagaMessageType(String wireName, boolean fromParticipant) {
        this(wireName, fromParticipant, true);
    }

    SagaMessageType(String wireName, boolean fromParticipant, boolean transition) {
        this.wireName = wireName;
        this.fromParticipant = fromParticipant;
        this.transition = transition;
    }

    /** Whether the message drives the saga state machine (false: a notice handled without a transition). */
    public boolean transition() {
        return transition;
    }

    /**
     * Recognises only the types allowed to arrive from Kafka. Operator decisions (REVIEW_*) are deliberately not recognised
     * here: otherwise anyone able to write to the topic could bypass manual review.
     */
    public static Optional<SagaMessageType> fromParticipantWire(String wireName) {
        return Arrays.stream(values())
                .filter(type -> type.fromParticipant && type.wireName.equals(wireName))
                .findFirst();
    }
}
