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

    public SagaMessenger(OutboxService outbox, TopicProperties topics) {
        this.outbox = outbox;
        this.topics = topics;
    }

    /** Відправляє команду, що відповідає поточному стану. Для станів без очікування нічого не робить. */
    public void sendCommandFor(Transfer t, int attempt) {
        SagaCommand.forStatus(t.getStatus()).ifPresent(command -> {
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
        });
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
