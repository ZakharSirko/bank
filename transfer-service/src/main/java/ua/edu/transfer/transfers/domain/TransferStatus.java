package ua.edu.transfer.transfers.domain;

/**
 * A state is what the saga is waiting for. Each waiting state has exactly one outgoing command that can safely be
 * re-sent (see SagaCommand.forStatus).
 */
public enum TransferStatus {
    FRAUD_CHECK,      // waiting for the fraud decision
    MANUAL_REVIEW,    // waiting for the operator's decision
    RESERVING,        // waiting for the reservation
    CREDITING,        // waiting for the beneficiary credit
    COMPLETING,       // waiting for the debit to be finalised
    COMPENSATING,     // waiting for the reservation release (compensation)
    SCREENING,        // v3: waiting for the fraud check and the reservation, sent together
    SETTLING,         // v3: waiting for the atomic settlement (credit + debit in one transaction)
    COMPLETED,        // terminal: success
    REJECTED,         // terminal: refused before any balance changed (fraud, insufficient funds)
    FAILED,           // terminal: failed, compensation done
    ACTION_REQUIRED;  // terminal for the saga: outcome unknown, an operator must reconcile

    /** Waiting for another service's reply (these states have a timeout and command retries). */
    public boolean isWaitingForParticipant() {
        return switch (this) {
            case FRAUD_CHECK, RESERVING, CREDITING, COMPLETING, COMPENSATING, SCREENING, SETTLING -> true;
            default -> false;
        };
    }

    public boolean isTerminal() {
        return switch (this) {
            case COMPLETED, REJECTED, FAILED, ACTION_REQUIRED -> true;
            default -> false;
        };
    }
}
