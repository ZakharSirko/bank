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

    @Test
    void producesChoreographyEvents_ofTheTransferService() {
        for (String type : List.of(ChoreographyEvent.TRANSFER_REQUESTED, ChoreographyEvent.REVIEW_APPROVED,
                ChoreographyEvent.REVIEW_REJECTED)) {
            assertProduces("choreography-event", new ChoreographyEvent(UUID.randomUUID(), type, transfer, source,
                    destination, amount, UUID.randomUUID(), null, Instant.now()));
        }
    }

    @Test
    void consumesChoreographyEvents_andRecognisesEveryParticipantType() {
        assertThat(consume("choreography-event", ChoreographyEvent.class)).isNotEmpty();
        for (String type : enumOf("choreography-event", "eventType")) {
            if (List.of(ChoreographyEvent.TRANSFER_REQUESTED, ChoreographyEvent.REVIEW_APPROVED,
                    ChoreographyEvent.REVIEW_REJECTED).contains(type)) {
                continue; // transfer-service's own events
            }
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }

    @Test
    void consumesAccountReplies_andRecognisesEveryType() {
        assertThat(consume("account-reply", ReplyMessage.class)).isNotEmpty();
        for (String type : enumOf("account-reply", "eventType")) {
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }

    @Test
    void consumesFraudReplies_andRecognisesEveryType() {
        assertThat(consume("fraud-reply", ReplyMessage.class)).extracting(ReplyMessage::reason)
                .contains("FRAUD_REVIEW:LARGE_AMOUNT;score=60");
        for (String type : enumOf("fraud-reply", "eventType")) {
            assertThat(SagaMessageType.fromParticipantWire(type)).as(type).isPresent();
        }
    }
}
