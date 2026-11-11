package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.Arrays;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static ua.edu.transfer.transfers.domain.TransferStatus.*;
import static ua.edu.transfer.transfers.saga.SagaMessageType.*;

/** Plain unit tests of the state machine: no Spring, database or Kafka. */
class SagaTransitionsTest {

    private static TransferStatus apply(TransferStatus from, SagaMessageType message) {
        return SagaTransitions.next(from, message)
                .orElseThrow(() -> new AssertionError(from + " + " + message + " must be a valid transition"));
    }

    @Test
    void happyPath() {
        TransferStatus status = FRAUD_CHECK;
        status = apply(status, FRAUD_APPROVED);
        assertEquals(RESERVING, status);
        status = apply(status, FUNDS_RESERVED);
        assertEquals(CREDITING, status);
        status = apply(status, CREDITED);
        assertEquals(COMPLETING, status);
        status = apply(status, DEBITED);
        assertEquals(COMPLETED, status);
    }

    @Test
    void creditFailure_triggersCompensation_thenFailed() {
        TransferStatus status = apply(CREDITING, CREDIT_FAILED);
        assertEquals(COMPENSATING, status);
        assertEquals(FAILED, apply(status, FUNDS_RELEASED));
    }

    @Test
    void participantRefusalToDebitOrRelease_goesToOperator() {
        assertEquals(ACTION_REQUIRED, apply(COMPLETING, DEBIT_FAILED));
        assertEquals(ACTION_REQUIRED, apply(COMPENSATING, RELEASE_FAILED));
        assertTrue(SagaTransitions.next(CREDITING, DEBIT_FAILED).isEmpty());     // wrong step
        assertTrue(SagaTransitions.next(COMPLETING, RELEASE_FAILED).isEmpty());
        assertEquals(Optional.of(DEBIT_FAILED), SagaMessageType.fromParticipantWire("DebitFailed"));
        assertEquals(Optional.of(RELEASE_FAILED), SagaMessageType.fromParticipantWire("ReleaseFailed"));
    }

    @Test
    void rejectionsHappenBeforeAnyBalanceChange() {
        assertEquals(REJECTED, apply(FRAUD_CHECK, FRAUD_REJECTED));
        assertEquals(REJECTED, apply(RESERVING, RESERVE_FAILED));
    }

    @Test
    void manualReview_canContinueOrReject() {
        assertEquals(MANUAL_REVIEW, apply(FRAUD_CHECK, FRAUD_REVIEW));
        assertEquals(RESERVING, apply(MANUAL_REVIEW, REVIEW_APPROVED));
        assertEquals(REJECTED, apply(MANUAL_REVIEW, REVIEW_REJECTED));
    }

    @Test
    void terminalStatesIgnoreEveryMessage_exceptManualResolutionOfActionRequired() {
        for (TransferStatus status : TransferStatus.values()) {
            if (!status.isTerminal()) continue;
            for (SagaMessageType message : SagaMessageType.values()) {
                boolean resolution = status == ACTION_REQUIRED && (message == MANUAL_COMPLETE || message == MANUAL_ROLLBACK);
                assertEquals(resolution, SagaTransitions.next(status, message).isPresent(),
                        status + " + " + message);
            }
        }
    }

    @Test
    void manualResolution_isAcceptedOnlyInActionRequired_andOnlyFromOperator() {
        assertEquals(CREDITING, apply(ACTION_REQUIRED, MANUAL_COMPLETE));      // credit again (idempotent) and debit
        assertEquals(COMPENSATING, apply(ACTION_REQUIRED, MANUAL_ROLLBACK));   // release the reservation
        for (TransferStatus status : TransferStatus.values()) {
            if (status == ACTION_REQUIRED) continue;
            assertTrue(SagaTransitions.next(status, MANUAL_COMPLETE).isEmpty(), status + " + MANUAL_COMPLETE");
            assertTrue(SagaTransitions.next(status, MANUAL_ROLLBACK).isEmpty(), status + " + MANUAL_ROLLBACK");
        }
        assertTrue(SagaMessageType.fromParticipantWire("ManualComplete").isEmpty());
        assertTrue(SagaMessageType.fromParticipantWire("ManualRollback").isEmpty());
    }

    @Test
    void operatorDecisions_areAcceptedOnlyInManualReview() {
        for (TransferStatus status : TransferStatus.values()) {
            if (status == MANUAL_REVIEW) continue;
            assertTrue(SagaTransitions.next(status, REVIEW_APPROVED).isEmpty(), status + " + REVIEW_APPROVED");
            assertTrue(SagaTransitions.next(status, REVIEW_REJECTED).isEmpty(), status + " + REVIEW_REJECTED");
        }
    }

    @Test
    void staleOrUnexpectedMessages_areIgnored() {
        assertTrue(SagaTransitions.next(CREDITING, DEBITED).isEmpty());
        assertTrue(SagaTransitions.next(RESERVING, CREDITED).isEmpty());
        assertTrue(SagaTransitions.next(COMPLETING, FUNDS_RESERVED).isEmpty()); // a late reply
        assertTrue(SagaTransitions.next(FRAUD_CHECK, FUNDS_RESERVED).isEmpty());
    }

    @Test
    void everyMessageTypeIsUsedInSomeTransition() {
        // v1 (orchestration, and the v2 projection) or v3 (RASS: Settled / SettleFailed exist only there)
        for (SagaMessageType message : SagaMessageType.values()) {
            boolean used = Arrays.stream(TransferStatus.values())
                    .anyMatch(status -> SagaTransitions.next(status, message).isPresent()
                            || RassTransitions.next(new RassTransitions.State(status, null, null), message, null).isPresent()
                            || RassTransitions.next(new RassTransitions.State(status, "APPROVED", "RESERVED"), message, null).isPresent());
            if (message.transition()) {
                assertTrue(used, message + " is never used (dead contract)");
            } else {
                // declared non-transition (SagaMessageType): it must never drive the state machine; its handling in
                // TransferSagaService.handle is tested in TransferFlowIntegrationTest
                // (stepDelayed_postponesTheDeadline_withoutCountingAnAttempt, creditReturned_marksTheTransfer_keepsItsStatus_once)
                assertFalse(used, message + " is declared a non-transition but drives a transition");
            }
        }
        assertEquals(java.util.EnumSet.of(SagaMessageType.STEP_DELAYED, SagaMessageType.CREDIT_RETURNED),
                Arrays.stream(SagaMessageType.values()).filter(message -> !message.transition())
                        .collect(java.util.stream.Collectors.toCollection(() -> java.util.EnumSet.noneOf(SagaMessageType.class))),
                "only these notices are exempt from the dead-contract check");
    }

    @Test
    void everyWaitingStatusHasACommand_andOnlyWaitingStatuses() {
        for (TransferStatus status : TransferStatus.values()) {
            if (status == SCREENING) {
                // v3 waits for TWO replies (fraud and reservation): RassSaga picks the commands, not forStatus
                assertTrue(status.isWaitingForParticipant());
                assertTrue(SagaCommand.forStatus(status).isEmpty());
                continue;
            }
            assertEquals(status.isWaitingForParticipant(), SagaCommand.forStatus(status).isPresent(),
                    "command presence must match waiting flag for " + status);
        }
    }

    @Test
    void participantsCannotForgeOperatorDecisions() {
        assertTrue(SagaMessageType.fromParticipantWire("ReviewApproved").isEmpty());
        assertTrue(SagaMessageType.fromParticipantWire("ReviewRejected").isEmpty());
        assertEquals(Optional.of(FUNDS_RESERVED), SagaMessageType.fromParticipantWire("FundsReserved"));
        assertTrue(SagaMessageType.fromParticipantWire("Unknown").isEmpty());
    }
}
