package ua.edu.transfer.transfers.domain;

/**
 * Saga version of a transfer (chosen by the create endpoint, stored with the transfer).
 * <ul>
 *   <li>{@link #ORCHESTRATION}: v1, POST /api/v1/transfers. The orchestrator (transfer-service) sends CheckFraud ->
 *       ReserveFunds -> CreditBeneficiary -> ConfirmDebit one after another and owns timeouts and compensations.</li>
 *   <li>{@link #CHOREOGRAPHY}: v2, POST /api/v2/transfers. No coordinator: participants react to each other's events on
 *       transfer.choreography; transfer-service only projects the status from them (read model).</li>
 *   <li>{@link #PARALLEL}: v3, POST /api/v3/transfers. The orchestrator sends CheckFraud and ReserveFunds at once
 *       (speculative reservation), and one SettleTransfer command credits and debits (atomic settlement).</li>
 * </ul>
 */
public enum SagaVersion {
    ORCHESTRATION("v1"),
    CHOREOGRAPHY("v2"),
    PARALLEL("v3");

    private final String api;

    SagaVersion(String api) {
        this.api = api;
    }

    /** Label for metrics and API responses: v1, v2, v3. */
    public String api() {
        return api;
    }
}
