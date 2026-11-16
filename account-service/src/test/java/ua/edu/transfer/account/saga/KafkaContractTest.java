package ua.edu.transfer.account.saga;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.account.saga.Contracts.*;

/** account-service: consumer of saga-command, producer of account-reply and transaction-booked. */
class KafkaContractTest {

    @Test
    void consumesSagaCommands_andRecognisesItsCommandTypes() {
        assertThat(consume("saga-command", AccountCommand.class)).isNotEmpty();
        for (String type : enumOf("saga-command", "commandType")) {
            if (!type.equals("CheckFraud")) {      // a fraud command, not for accounts
                assertThat(SagaCommandType.fromWire(type)).as(type).isPresent();
            }
        }
    }

    @Test
    void producesReplies_forEveryReplyType() {
        for (SagaReplyType type : SagaReplyType.values()) {
            assertProduces("account-reply", new SagaReply(UUID.randomUUID(), type.wireName(), UUID.randomUUID(),
                    UUID.randomUUID(), type.name().endsWith("FAILED") ? "NO_RESERVATION" : null, Instant.now()));
            assertProduces("account-reply", new SagaReply(UUID.randomUUID(), type.wireName(), UUID.randomUUID(),
                    UUID.randomUUID(), null, Instant.now(), UUID.randomUUID())); // with causationId, as every step reply
        }
        assertThat(enumOf("account-reply", "eventType"))
                .containsExactlyInAnyOrderElementsOf(Arrays.stream(SagaReplyType.values()).map(SagaReplyType::wireName).toList());
    }

    @Test
    void producesChoreographyEvents_forItsSteps() {
        for (SagaReplyType type : SagaReplyType.values()) {
            if (type == SagaReplyType.SETTLED || type == SagaReplyType.SETTLE_FAILED) {
                continue; // atomic settlement exists only in v3 (orchestration), not in choreography
            }
            if (type == SagaReplyType.STEP_DELAYED || type == SagaReplyType.CREDIT_RETURNED) {
                continue; // replies to the orchestrator only (account.replies), never choreography events
            }
            assertProduces("choreography-event", new ChoreographyEvent(UUID.randomUUID(), type.wireName(), UUID.randomUUID(),
                    UUID.randomUUID(), UUID.randomUUID(),
                    new ChoreographyEvent.Money(new BigDecimal("300.00"), ua.edu.transfer.account.domain.CurrencyCode.UAH),
                    UUID.randomUUID(), type.wireName().endsWith("Failed") ? "INSUFFICIENT_FUNDS" : null, Instant.now()));
        }
    }

    @Test
    void consumesChoreographyEvents() {
        assertThat(consume("choreography-event", ChoreographyEvent.class)).extracting(ChoreographyEvent::eventType)
                .contains("FundsReserved", "ReleaseRequested");
    }

    @Test
    void producesBookings_forTransfersAndDeposits() {
        TransactionBookedEvent.Money money = new TransactionBookedEvent.Money(new BigDecimal("300.0000"), "UAH");
        assertProduces("transaction-booked", new TransactionBookedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "DEBIT", money, new TransactionBookedEvent.Counterparty("Bob main", "UA26981403988", null),
                "TRANSFER", List.of(), Instant.now()));
        assertProduces("transaction-booked", new TransactionBookedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), "CREDIT", money, null, "DEPOSIT", List.of(), Instant.now()));
    }
}
