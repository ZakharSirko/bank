package ua.edu.transfer.account.saga;

/** Відповіді оркестратору (назви як у SagaMessageType transfer-service). */
public enum SagaReplyType {
    FUNDS_RESERVED("FundsReserved"),
    RESERVE_FAILED("ReserveFailed"),
    CREDITED("Credited"),
    CREDIT_FAILED("CreditFailed"),
    DEBITED("Debited"),
    FUNDS_RELEASED("FundsReleased");

    private final String wireName;

    SagaReplyType(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }
}
