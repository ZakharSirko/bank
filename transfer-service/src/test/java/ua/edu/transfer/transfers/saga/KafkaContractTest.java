package ua.edu.transfer.transfers.saga;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.messaging.ReplyMessage;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.transfers.saga.Contracts.*;

/** transfer-service: producer of saga-command and transfer-event, consumer of account-reply and fraud-reply. */
class KafkaContractTest {

    final UUID transfer = UUID.randomUUID();
    final UUID source = UUID.randomUUID();
    final UUID destination = UUID.randomUUID();
    final MoneyDto amount = new MoneyDto(new BigDecimal("300.00"), CurrencyCode.UAH);

    @Test
    void producesSagaCommands_forEveryCommandType() {
        for (SagaCommand command : SagaCommand.values()) {
            assertProduces("saga-command", new CommandMessage(UUID.randomUUID(), command.wireName(), transfer, source,
                    source, destination, amount, 1, Instant.now(), UUID.randomUUID()));
        }
        assertThat(enumOf("saga-command", "commandType"))
                .containsExactlyInAnyOrderElementsOf(Arrays.stream(SagaCommand.values()).map(SagaCommand::wireName).toList());
    }

    @Test
    void producesTransferEvents_forEveryOutcomeAndStatus() {
        for (String type : List.of("TransferCreated", "TransferCompleted", "TransferRejected", "TransferFailed", "TransferActionRequired")) {
            for (TransferStatus status : TransferStatus.values()) {
                assertProduces("transfer-event", new TransferEventMessage(UUID.randomUUID(), type, transfer, source,
                        destination, amount, status, status == TransferStatus.REJECTED ? "INSUFFICIENT_FUNDS" : null,
                        Instant.now(), null));
            }
        }
    }

    /** Choreography events transfer-service publishes itself (ReleaseRequested: operator rollback of a v2 transfer). */
    private static final List<String> OWN_EVENTS = List.of(ChoreographyEvent.TRANSFER_REQUESTED,
            ChoreographyEvent.REVIEW_APPROVED, ChoreographyEvent.REVIEW_REJECTED, ChoreographyEvent.RELEASE_REQUESTED);

    @Test
    void producesChoreographyEvents_ofTheTransferService() {
        for (String type : OWN_EVENTS) {
            assertProduces("choreography-event", new ChoreographyEvent(UUID.randomUUID(), type, transfer, source,
                    destination, amount, UUID.randomUUID(), null, Instant.now()));
        }
    }

    @Test
    void consumesChoreographyEvents_andRecognisesEveryParticipantType() {
        assertThat(consume("choreography-event", ChoreographyEvent.class)).isNotEmpty();
        for (String type : enumOf("choreography-event", "eventType")) {
            if (OWN_EVENTS.contains(type)) {
                // transfer-service's own events: never taken for a participant's (that would let anyone fake them)
                assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isEmpty();
                continue;
            }
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }

    @Test
    void consumesAccountReplies_andRecognisesEveryType() {
        assertThat(consume("account-reply", ReplyMessage.class)).isNotEmpty()
                .as("a reply may carry the commandId it answers").anyMatch(reply -> reply.causationId() != null);
        for (String type : enumOf("account-reply", "eventType")) {
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }

    @Test
    void consumesFraudReplies_andRecognisesEveryType() {
        assertThat(consume("fraud-reply", ReplyMessage.class)).extracting(ReplyMessage::reason)
                .contains("FRAUD_REVIEW:LARGE_AMOUNT;score=60");
        assertThat(consume("fraud-reply", ReplyMessage.class)).anyMatch(reply -> reply.causationId() != null);
        for (String type : enumOf("fraud-reply", "eventType")) {
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }
}
