package ua.edu.transfer.fraud.messaging;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.fraud.domain.Decision;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.fraud.messaging.Contracts.*;

/** fraud-service: consumer of saga-command (CheckFraud) and transfer-event, producer of fraud-reply. */
class KafkaContractTest {

    @Test
    void consumesCheckFraudCommands() {
        List<FraudCommand> commands = consume("saga-command", FraudCommand.class);
        assertThat(commands).extracting(FraudCommand::commandType).contains(FraudCommand.CHECK_FRAUD);
        assertThat(enumOf("saga-command", "commandType")).contains(FraudCommand.CHECK_FRAUD);
    }

    @Test
    void consumesTransferEvents() {
        assertThat(consume("transfer-event", TransferEventListener.TransferEvent.class))
                .extracting(TransferEventListener.TransferEvent::eventType).contains("TransferCompleted");
    }

    @Test
    void consumesTransferRequested_andProducesDecisionEvents() {
        assertThat(consume("choreography-event", ChoreographyEvent.class)).extracting(ChoreographyEvent::eventType)
                .contains("TransferRequested");
        for (Decision decision : Decision.values()) {
            assertProduces("choreography-event", new ChoreographyEvent(UUID.randomUUID(), decision.eventType(),
                    UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                    new ChoreographyEvent.Money(new java.math.BigDecimal("300.00"), ua.edu.transfer.fraud.domain.CurrencyCode.UAH),
                    null, decision == Decision.APPROVE ? null : "FRAUD_" + decision + ":LARGE_AMOUNT;score=60", Instant.now()));
        }
    }

    @Test
    void producesReplies_forEveryDecision() {
        for (Decision decision : Decision.values()) {
            assertProduces("fraud-reply", new FraudReply(UUID.randomUUID(), decision.eventType(), UUID.randomUUID(),
                    decision == Decision.APPROVE ? null : "FRAUD_" + decision + ":LARGE_AMOUNT;score=60",
                    decision.name(), 60, List.of("LARGE_AMOUNT"), Instant.now()));
            assertProduces("fraud-reply", new FraudReply(UUID.randomUUID(), decision.eventType(), UUID.randomUUID(),
                    null, decision.name(), 60, List.of("LARGE_AMOUNT"), Instant.now(), UUID.randomUUID()));
        }
        assertThat(enumOf("fraud-reply", "eventType"))
                .containsExactlyInAnyOrderElementsOf(List.of(Decision.values()).stream().map(Decision::eventType).toList());
    }
}
