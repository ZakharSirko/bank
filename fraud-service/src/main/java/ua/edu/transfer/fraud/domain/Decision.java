package ua.edu.transfer.fraud.domain;

/** Fraud decision. Event names as in transfer-service's SagaMessageType. */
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
