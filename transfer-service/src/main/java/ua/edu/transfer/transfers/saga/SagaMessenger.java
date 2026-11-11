package ua.edu.transfer.transfers.saga;

import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.TopicProperties;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.dto.MoneyDto;
import ua.edu.transfer.transfers.outbox.OutboxService;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/** All outgoing messages go through the outbox, i.e. in the same transaction as the transfer change. */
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

    /** Sends the command of the current state; does nothing for states that wait for nothing. */
    public void sendCommandFor(Transfer transfer, int attempt) {
        SagaCommand.forStatus(transfer.getStatus()).ifPresent(command -> sendCommand(transfer, command, attempt));
    }

    /** Sends a given command (v3 sends two at once). */
    public void sendCommand(Transfer transfer, SagaCommand command, int attempt) {
        boolean toFraud = command == SagaCommand.CHECK_FRAUD;
        UUID accountId = command == SagaCommand.CREDIT_BENEFICIARY
                ? transfer.getDestinationAccountId() : transfer.getSourceAccountId();
        String topic = toFraud ? topics.fraudCommands() : topics.accountCommands();
        // key = account: operations on one account stay ordered within a partition
        String key = toFraud ? transfer.getId().toString() : accountId.toString();
        UUID commandId = commandId(transfer, command);

        CommandMessage payload = new CommandMessage(commandId, command.wireName(), transfer.getId(), accountId,
                transfer.getSourceAccountId(), transfer.getDestinationAccountId(),
                new MoneyDto(transfer.getAmount(), transfer.getCurrency()), attempt, Instant.now(), transfer.getInitiatorId());
        outbox.enqueue(UUID.randomUUID(), topic, key, command.wireName(), payload);
        metrics.message(transfer, command.wireName());
    }

    /** The same commandId for retries of one step (the participant deduplicates); a new round gets new ids. */
    static UUID commandId(Transfer transfer, SagaCommand command) {
        String round = transfer.getCommandRound() == 0 ? "" : ":r" + transfer.getCommandRound();
        return UUID.nameUUIDFromBytes((transfer.getId() + ":" + command.wireName() + round).getBytes(StandardCharsets.UTF_8));
    }

    /** v2: a choreography event with the whole transfer (each participant has everything for its step). */
    public void publishChoreography(Transfer transfer, String eventType, String reason) {
        UUID eventId = UUID.randomUUID();
        ChoreographyEvent event = new ChoreographyEvent(eventId, eventType, transfer.getId(), transfer.getSourceAccountId(),
                transfer.getDestinationAccountId(), new MoneyDto(transfer.getAmount(), transfer.getCurrency()), transfer.getInitiatorId(),
                reason, Instant.now());
        outbox.enqueue(eventId, topics.choreography(), transfer.getId().toString(), eventType, event);
        metrics.message(transfer, eventType);
    }

    public void publishCreated(Transfer transfer) {
        publish(transfer, "TransferCreated");
    }

    /** An event about the final outcome (history, notifications); nothing for intermediate states. */
    public void publishOutcome(Transfer transfer) {
        String type = switch (transfer.getStatus()) {
            case COMPLETED -> "TransferCompleted";
            case REJECTED -> "TransferRejected";
            case FAILED -> "TransferFailed";
            case ACTION_REQUIRED -> "TransferActionRequired";
            default -> null;
        };
        if (type != null) {
            publish(transfer, type);
        }
    }

    private void publish(Transfer transfer, String eventType) {
        UUID eventId = UUID.randomUUID();
        TransferEventMessage payload = new TransferEventMessage(eventId, eventType, transfer.getId(),
                transfer.getSourceAccountId(), transfer.getDestinationAccountId(),
                new MoneyDto(transfer.getAmount(), transfer.getCurrency()), transfer.getStatus(), transfer.getReason(), Instant.now(),
                transfer.getInitiatorId());
        outbox.enqueue(eventId, topics.transferEvents(), transfer.getId().toString(), eventType, payload);
    }
}
