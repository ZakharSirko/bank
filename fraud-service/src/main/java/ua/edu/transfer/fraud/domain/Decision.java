package ua.edu.transfer.fraud.domain;

/** Рішення антифроду. Назви подій - як у SagaMessageType transfer-service. */
public enum Decision {
    APPROVE("FraudApproved"),
    REVIEW("FraudReview"),
    REJECT("FraudRejected");

    private final String eventType;

    Decision(String eventType) {
        this.eventType = eventType;
    }

    public String eventType() {
        return eventType;
    }
}
