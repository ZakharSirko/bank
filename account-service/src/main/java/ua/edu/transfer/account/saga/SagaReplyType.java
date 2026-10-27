package ua.edu.transfer.account.saga;

/** Replies to the orchestrator (names as in transfer-service's SagaMessageType). */
public enum SagaReplyType {
    FUNDS_RESERVED("FundsReserved"),
    RESERVE_FAILED("ReserveFailed"),
    CREDITED("Credited"),
    CREDIT_FAILED("CreditFailed"),
    DEBITED("Debited"),
    DEBIT_FAILED("DebitFailed"),
    FUNDS_RELEASED("FundsReleased"),
    RELEASE_FAILED("ReleaseFailed"),
    SETTLED("Settled"),
    SETTLE_FAILED("SettleFailed");

    private final String wireName;

    SagaReplyType(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }
}
