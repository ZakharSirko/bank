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
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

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

    /**
     * A duplicate whose reply went out less than this ago is a redelivery (the reply is on its way); an orchestrator
     * retry comes after its step timeout (10 s), so its reply is published again.
     */
    private final Duration resendAfter;
    /** Replies carry the commandId they answer (app.saga.causation-dedup). */
    private final boolean causationDedup;

    SagaReplies(OutboxService outbox, TopicProperties topics,
                @Value("${app.saga.reserve-extra-latency:0ms}") Duration reserveExtraLatency,
                @Value("${app.saga.resend-reply-after:5s}") Duration resendAfter,
                @Value("${app.saga.causation-dedup:false}") boolean causationDedup) {
        this.causationDedup = causationDedup;
        this.outbox = outbox;
        this.topics = topics;
        this.reserveExtraLatency = reserveExtraLatency;
        this.resendAfter = resendAfter;
    }

    CommandResult reply(AccountCommand command, Channel channel, SagaReplyType type, String reason) {
        UUID eventId = replyId(command);
        Duration delay = type == SagaReplyType.FUNDS_RESERVED || type == SagaReplyType.RESERVE_FAILED
                ? reserveExtraLatency : Duration.ZERO;
        if (channel == Channel.CHOREOGRAPHY) {
            ChoreographyEvent event = new ChoreographyEvent(eventId, type.wireName(), command.transferId(),
                    command.sourceAccountId(), command.destinationAccountId(),
                    new ChoreographyEvent.Money(command.amount().value(), command.amount().currency()), command.initiatorId(),
                    reason, Instant.now());
            outbox.enqueue(eventId, "Transfer", command.transferId().toString(), type.wireName(), topics.choreography(), event, delay);
        } else {
            SagaReply payload = new SagaReply(eventId, type.wireName(), command.transferId(), command.accountId(), reason, Instant.now(),
                    causationDedup ? command.commandId() : null);
            outbox.enqueue(eventId, "Transfer", command.transferId().toString(), type.wireName(), topics.accountReplies(), payload, delay);
        }
        return CommandResult.replied(type, reason);
    }

    /** Deterministic id: a redelivered command produces the same reply id, so consumers deduplicate it. */
    static UUID replyId(AccountCommand command) {
        return UUID.nameUUIDFromBytes((command.commandId() + ":reply").getBytes(StandardCharsets.UTF_8));
    }

    /**
     * A duplicate command (an orchestrator retry): its reply may have been lost downstream (e.g. dead-lettered), and
     * without an answer the retry never converges. The original reply is published again when still in the outbox;
     * otherwise the reply the state determines without doubt ({@link StateReplies}); otherwise nothing.
     * @return whether a reply goes out
     */
    boolean resend(AccountCommand command, Channel channel, Supplier<Optional<SagaReplyType>> fromState) {
        if (outbox.republishIfOlder(replyId(command), Instant.now().minus(resendAfter)) != OutboxService.Presence.GONE) {
            return true;
        }
        Optional<SagaReplyType> type = fromState.get();
        type.ifPresent(reply -> reply(command, channel, reply, null));
        return type.isPresent();
    }
}
