package ua.edu.transfer.account.saga;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * The result of a step, written to the outbox in the step's transaction: a reply to the orchestrator (v1, v3) or a
 * choreography event for the next participant (v2). Both are keyed by transferId, as the topic contracts require.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class SagaReplies {

    private final OutboxService outbox;
    private final TopicProperties topics;
    /** Artificial delay of reserve replies only (app.saga.reserve-extra-latency): a slow core-banking hold, for RASS experiments. */
    private final Duration reserveExtraLatency;

    SagaReplies(OutboxService outbox, TopicProperties topics,
                @Value("${app.saga.reserve-extra-latency:0ms}") Duration reserveExtraLatency) {
        this.outbox = outbox;
        this.topics = topics;
        this.reserveExtraLatency = reserveExtraLatency;
    }

    CommandResult reply(AccountCommand command, Channel channel, SagaReplyType type, String reason) {
        // deterministic id: a redelivered command produces the same reply id, so consumers deduplicate it
        UUID eventId = UUID.nameUUIDFromBytes((command.commandId() + ":reply").getBytes(StandardCharsets.UTF_8));
        Duration delay = type == SagaReplyType.FUNDS_RESERVED || type == SagaReplyType.RESERVE_FAILED
                ? reserveExtraLatency : Duration.ZERO;
        if (channel == Channel.CHOREOGRAPHY) {
            ChoreographyEvent event = new ChoreographyEvent(eventId, type.wireName(), command.transferId(),
                    command.sourceAccountId(), command.destinationAccountId(),
                    new ChoreographyEvent.Money(command.amount().value(), command.amount().currency()), command.initiatorId(),
                    reason, Instant.now());
            outbox.enqueue(eventId, "Transfer", command.transferId().toString(), type.wireName(), topics.choreography(), event, delay);
        } else {
            SagaReply payload = new SagaReply(eventId, type.wireName(), command.transferId(), command.accountId(), reason, Instant.now());
            outbox.enqueue(eventId, "Transfer", command.transferId().toString(), type.wireName(), topics.accountReplies(), payload, delay);
        }
        return CommandResult.replied(type, reason);
    }
}
