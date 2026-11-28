package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static ua.edu.transfer.transfers.domain.TransferStatus.*;
import static ua.edu.transfer.transfers.saga.RassTransitions.*;
import static ua.edu.transfer.transfers.saga.SagaMessageType.*;

/** The v3 (RASS) state machine in both modes: plain unit tests, no Spring, no database. */
class RassTransitionsTest {

    private static Step step(TransferStatus status, String fraud, String funds, SagaMessageType message, String reason) {
        return RassTransitions.next(new State(status, fraud, funds), message, reason)
                .orElseThrow(() -> new AssertionError(status + " + " + message + " must be a valid transition"));
    }

    private static Step step(Step previous, SagaMessageType message, String reason) {
        return step(previous.status(), previous.fraud(), previous.funds(), message, reason);
    }

    // ---------- SPECULATIVE ----------

    @Test
    void speculative_bothStepsSucceed_inAnyOrder_thenOneAtomicSettlement() {
        Step reservedFirst = step(SCREENING, null, null, FUNDS_RESERVED, null);
        assertEquals(SCREENING, reservedFirst.status());                    // waiting for the fraud check
        assertTrue(reservedFirst.commands().isEmpty());
        Step settle = step(reservedFirst, FRAUD_APPROVED, null);
        assertEquals(SETTLING, settle.status());
        assertEquals(List.of(SagaCommand.SETTLE_TRANSFER), settle.commands());

        Step fraudFirst = step(SCREENING, null, null, FRAUD_APPROVED, null);
        assertEquals(SCREENING, fraudFirst.status());
        assertEquals(SETTLING, step(fraudFirst, FUNDS_RESERVED, null).status());

        assertEquals(COMPLETED, step(settle, SETTLED, null).status());
    }

    @Test
    void speculative_fraudRejectsAfterReservation_compensates_andEndsRejected() {
        Step reserved = step(SCREENING, null, null, FUNDS_RESERVED, null);
        Step compensating = step(reserved, FRAUD_REJECTED, "FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");

        assertEquals(COMPENSATING, compensating.status());
        assertEquals(List.of(SagaCommand.RELEASE_FUNDS), compensating.commands());
        assertTrue(compensating.wasted(), "the speculative reservation turned out wasted");
        Step released = step(compensating, FUNDS_RELEASED, null);
        assertEquals(REJECTED, released.status(), "a fraud refusal is REJECTED, not FAILED");
        assertTrue(released.keepReason(), "the fraud reason is kept");
    }

    @Test
    void speculative_fraudRejectsBeforeReservation_waitsForReserve_thenReleases() {
        Step rejected = step(SCREENING, null, null, FRAUD_REJECTED, "FRAUD_REJECT:VERY_LARGE_AMOUNT;score=100");
        assertEquals(SCREENING, rejected.status());
        assertEquals("FRAUD_REJECT:VERY_LARGE_AMOUNT;score=100", rejected.reason());
        Step compensating = step(rejected, FUNDS_RESERVED, null);
        assertEquals(COMPENSATING, compensating.status());
        assertTrue(compensating.wasted());
        assertTrue(compensating.keepReason());
    }

    @Test
    void speculative_reservationFails_rejectsImmediately_fraudVerdictNoLongerMatters() {
        Step rejected = step(SCREENING, null, null, RESERVE_FAILED, "INSUFFICIENT_FUNDS");
        assertEquals(REJECTED, rejected.status());
        assertEquals("INSUFFICIENT_FUNDS", rejected.reason());
        assertTrue(rejected.commands().isEmpty(), "no reservation, nothing to compensate");
        assertTrue(RassTransitions.next(new State(REJECTED, null, FAILED_OUTCOME), FRAUD_APPROVED, null).isEmpty());
    }

    @Test
    void speculative_review_holdsReservation_operatorApprovesOrRejects() {
        Step review = step(step(SCREENING, null, null, FUNDS_RESERVED, null), FRAUD_REVIEW, "FRAUD_REVIEW:LARGE_AMOUNT;score=60");
        assertEquals(MANUAL_REVIEW, review.status());
        assertEquals(RESERVED, review.funds(), "funds are held while the operator decides");

        Step approved = step(review, REVIEW_APPROVED, null);
        assertEquals(SETTLING, approved.status());
        assertEquals(List.of(SagaCommand.SETTLE_TRANSFER), approved.commands());

        Step rejected = step(review, REVIEW_REJECTED, "suspicious");
        assertEquals(COMPENSATING, rejected.status());
        assertEquals(REJECTED, step(rejected, FUNDS_RELEASED, null).status());
    }

    // ---------- CONSERVATIVE ----------

    @Test
    void conservative_sequentialSteps_noReservationBeforeFraudVerdict() {
        Step reserving = step(FRAUD_CHECK, null, null, FRAUD_APPROVED, null);
        assertEquals(RESERVING, reserving.status());
        assertEquals(List.of(SagaCommand.RESERVE_FUNDS), reserving.commands());
        Step settling = step(reserving, FUNDS_RESERVED, null);
        assertEquals(SETTLING, settling.status());
        assertEquals(List.of(SagaCommand.SETTLE_TRANSFER), settling.commands());
        assertEquals(COMPLETED, step(settling, SETTLED, null).status());
    }

    @Test
    void conservative_fraudRejects_withoutAnyCompensation() {
        Step rejected = step(FRAUD_CHECK, null, null, FRAUD_REJECTED, "FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");
        assertEquals(REJECTED, rejected.status());
        assertTrue(rejected.commands().isEmpty());
        assertFalse(rejected.wasted());

        Step review = step(FRAUD_CHECK, null, null, FRAUD_REVIEW, "FRAUD_REVIEW:LARGE_AMOUNT;score=60");
        assertEquals(MANUAL_REVIEW, review.status());
        assertEquals(RESERVING, step(review, REVIEW_APPROVED, null).status(), "the reservation only after the operator's decision");
        assertEquals(REJECTED, step(review, REVIEW_REJECTED, "no").status());
    }

    @Test
    void settlementFailure_releasesReservation_andFails() {
        Step compensating = step(SETTLING, APPROVED, RESERVED, SETTLE_FAILED, "BENEFICIARY_NOT_ACTIVE");
        assertEquals(COMPENSATING, compensating.status());
        assertEquals("BENEFICIARY_NOT_ACTIVE", compensating.reason());
        assertEquals(FAILED, step(compensating, FUNDS_RELEASED, null).status());
        assertEquals(ACTION_REQUIRED, step(compensating, RELEASE_FAILED, "CREDIT_ALREADY_BOOKED").status());
    }

    @Test
    void manualResolution_ofActionRequired() {
        assertEquals(SETTLING, step(ACTION_REQUIRED, APPROVED, RESERVED, MANUAL_COMPLETE, null).status());
        assertEquals(COMPENSATING, step(ACTION_REQUIRED, APPROVED, RESERVED, MANUAL_ROLLBACK, null).status());
    }

    @Test
    void terminalStatesIgnoreEverything() {
        for (TransferStatus status : List.of(COMPLETED, REJECTED, FAILED)) {
            for (SagaMessageType message : SagaMessageType.values()) {
                assertTrue(RassTransitions.next(new State(status, APPROVED, RESERVED), message, null).isEmpty(), status + " + " + message);
            }
        }
    }
}
