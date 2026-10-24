package ua.edu.transfer.transfers.saga;

import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.TopicProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.outbox.OutboxService;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/** Усі вихідні повідомлення йдуть через outbox, тобто в тій самій транзакції, що й зміна переказу. */
@Component
public class SagaMessenger {

    private final OutboxService outbox;
    private final TopicProperties topics;
    private final SagaMetrics metrics;

    public SagaMessenger(OutboxService outbox, TopicProperties topics, SagaMetrics metrics) {
        this.outbox = outbox;
        this.topics = topics;
        this.metrics = metrics;
    }

    /** Відправляє команду, що відповідає поточному стану. Для станів без очікування нічого не робить. */
    public void sendCommandFor(Transfer t, int attempt) {
        SagaCommand.forStatus(t.getStatus()).ifPresent(command -> sendCommand(t, command, attempt));
    }

    /** Відправляє конкретну команду (v3 надсилає дві команди одночасно). */
    public void sendCommand(Transfer t, SagaCommand command, int attempt) {
        boolean toFraud = command == SagaCommand.CHECK_FRAUD;
        UUID accountId = command == SagaCommand.CREDIT_BENEFICIARY
                ? t.getDestinationAccountId() : t.getSourceAccountId();
        String topic = toFraud ? topics.fraudCommands() : topics.accountCommands();
        // ключ = рахунок: операції над одним рахунком впорядковані в межах партиції
        String key = toFraud ? t.getId().toString() : accountId.toString();
        // той самий commandId для повторів одного кроку (учасник дедуплікує); новий раунд - нові id
        String round = t.getCommandRound() == 0 ? "" : ":r" + t.getCommandRound();
        UUID commandId = UUID.nameUUIDFromBytes(
                (t.getId() + ":" + command.wireName() + round).getBytes(StandardCharsets.UTF_8));

        CommandMessage payload = new CommandMessage(commandId, command.wireName(), t.getId(), accountId,
                t.getSourceAccountId(), t.getDestinationAccountId(),
                new MoneyDto(t.getAmount(), t.getCurrency()), attempt, Instant.now(), t.getInitiatorId());
        outbox.enqueue(UUID.randomUUID(), topic, key, command.wireName(), payload);
        metrics.message(t, command.wireName());
    }

    /** v2: подія хореографії з повними даними переказу (кожен учасник має все, щоб зробити свій крок). */
    public void publishChoreography(Transfer t, String eventType, String reason) {
        UUID eventId = UUID.randomUUID();
        ChoreographyEvent event = new ChoreographyEvent(eventId, eventType, t.getId(), t.getSourceAccountId(),
                t.getDestinationAccountId(), new MoneyDto(t.getAmount(), t.getCurrency()), t.getInitiatorId(),
                reason, Instant.now());
        outbox.enqueue(eventId, topics.choreography(), t.getId().toString(), eventType, event);
        metrics.message(t, eventType);
    }

    public void publishCreated(Transfer t) {
        publish(t, "TransferCreated");
    }

    /** Подія про кінцевий результат (для історії та сповіщень). Для проміжних станів нічого не відправляє. */
    public void publishOutcome(Transfer t) {
        String type = switch (t.getStatus()) {
            case COMPLETED -> "TransferCompleted";
            case REJECTED -> "TransferRejected";
            case FAILED -> "TransferFailed";
            case ACTION_REQUIRED -> "TransferActionRequired";
            default -> null;
        };
        if (type != null) {
            publish(t, type);
        }
    }

    private void publish(Transfer t, String eventType) {
        UUID eventId = UUID.randomUUID();
        TransferEventMessage payload = new TransferEventMessage(eventId, eventType, t.getId(),
                t.getSourceAccountId(), t.getDestinationAccountId(),
                new MoneyDto(t.getAmount(), t.getCurrency()), t.getStatus(), t.getReason(), Instant.now(),
                t.getInitiatorId());
        outbox.enqueue(eventId, topics.transferEvents(), t.getId().toString(), eventType, payload);
    }
}
