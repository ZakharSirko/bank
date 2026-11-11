package ua.edu.transfer.account.saga;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** Where a step result goes, under which id, and which replies carry the experiment delay. */
class SagaRepliesTest {

    private final OutboxService outbox = mock(OutboxService.class);
    private final SagaReplies replies = new SagaReplies(outbox,
            new TopicProperties("account.commands", "account.replies", "transaction.events", "transfer.choreography",
                    "account.credits"),
            Duration.ofMillis(300), Duration.ofSeconds(5), false);

    /** app.saga.causation-dedup on: the reply carries the commandId it answers; off (above): it carries none. */
    @Test
    void withCausationDedup_theReplyCarriesTheCommandId() {
        SagaReplies withCausation = new SagaReplies(outbox, new TopicProperties("account.commands", "account.replies",
                "transaction.events", "transfer.choreography", "account.credits"), Duration.ZERO, Duration.ofSeconds(5), true);
        AccountCommand command = command(UUID.randomUUID(), UUID.randomUUID());
        org.mockito.ArgumentCaptor<Object> payload = org.mockito.ArgumentCaptor.forClass(Object.class);

        withCausation.reply(command, Channel.ORCHESTRATION, SagaReplyType.FUNDS_RESERVED, null);
        replies.reply(command, Channel.ORCHESTRATION, SagaReplyType.FUNDS_RESERVED, null);

        verify(outbox, org.mockito.Mockito.times(2)).enqueue(any(), any(), any(), any(), any(), payload.capture(), any());
        assertThat(((SagaReply) payload.getAllValues().get(0)).causationId()).isEqualTo(command.commandId());
        assertThat(((SagaReply) payload.getAllValues().get(1)).causationId()).isNull();
    }

    private static AccountCommand command(UUID commandId, UUID transferId) {
        return new AccountCommand(commandId, "ReserveFunds", transferId, UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), new AccountCommand.Amount(new BigDecimal("10.00"), CurrencyCode.UAH), 0,
                Instant.now(), null);
    }

    @Test
    void orchestrationReply_goesToAccountReplies_keyedByTransfer_withADeterministicId() {
        UUID commandId = UUID.randomUUID();
        UUID transferId = UUID.randomUUID();
        AccountCommand command = command(commandId, transferId);

        CommandResult first = replies.reply(command, Channel.ORCHESTRATION, SagaReplyType.CREDITED, null);
        replies.reply(command, Channel.ORCHESTRATION, SagaReplyType.CREDITED, null);

        UUID expectedId = UUID.nameUUIDFromBytes((commandId + ":reply").getBytes());
        // a redelivered command yields the same reply id twice, so the orchestrator deduplicates it
        verify(outbox, org.mockito.Mockito.times(2)).enqueue(eq(expectedId), eq("Transfer"), eq(transferId.toString()),
                eq("Credited"), eq("account.replies"), any(SagaReply.class), eq(Duration.ZERO));
        assertThat(first.reply()).isEqualTo("Credited");
    }

    @Test
    void choreographyResult_isAnEventOnTheChoreographyTopic() {
        AccountCommand command = command(UUID.randomUUID(), UUID.randomUUID());

        replies.reply(command, Channel.CHOREOGRAPHY, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");

        verify(outbox).enqueue(any(UUID.class), eq("Transfer"), eq(command.transferId().toString()), eq("CreditFailed"),
                eq("transfer.choreography"), any(ChoreographyEvent.class), eq(Duration.ZERO));
    }

    @Test
    void onlyReserveRepliesCarryTheArtificialDelay() {
        AccountCommand command = command(UUID.randomUUID(), UUID.randomUUID());

        replies.reply(command, Channel.ORCHESTRATION, SagaReplyType.FUNDS_RESERVED, null);
        replies.reply(command, Channel.ORCHESTRATION, SagaReplyType.RESERVE_FAILED, "INSUFFICIENT_FUNDS");

        verify(outbox).enqueue(any(), any(), any(), eq("FundsReserved"), any(), any(), eq(Duration.ofMillis(300)));
        verify(outbox).enqueue(any(), any(), any(), eq("ReserveFailed"), any(), any(), eq(Duration.ofMillis(300)));
    }

    /** A duplicate command: the original reply is published again if it is still in the outbox, nothing is derived. */
    @Test
    void duplicate_republishesTheOriginalReply_whenStillInTheOutbox() {
        AccountCommand command = command(UUID.randomUUID(), UUID.randomUUID());
        org.mockito.Mockito.when(outbox.republishIfOlder(eq(SagaReplies.replyId(command)), any(Instant.class)))
                .thenReturn(OutboxService.Presence.PUBLISHED);

        assertThat(replies.resend(command, Channel.ORCHESTRATION, () -> {
            throw new AssertionError("state not needed");
        })).isTrue();
        verify(outbox, org.mockito.Mockito.never()).enqueue(any(), any(), any(), any(), any(), any(), any());
    }

    /** Purged from the outbox: the reply the state determines, under the same id; none when the state does not tell. */
    @Test
    void duplicate_derivesTheReplyFromState_onlyWhenItIsDetermined() {
        AccountCommand command = command(UUID.randomUUID(), UUID.randomUUID());
        org.mockito.Mockito.when(outbox.republishIfOlder(any(), any())).thenReturn(OutboxService.Presence.GONE);

        assertThat(replies.resend(command, Channel.ORCHESTRATION, java.util.Optional::empty)).isFalse();
        verify(outbox, org.mockito.Mockito.never()).enqueue(any(), any(), any(), any(), any(), any(), any());

        assertThat(replies.resend(command, Channel.ORCHESTRATION,
                () -> java.util.Optional.of(SagaReplyType.FUNDS_RESERVED))).isTrue();
        verify(outbox).enqueue(eq(SagaReplies.replyId(command)), eq("Transfer"), eq(command.transferId().toString()),
                eq("FundsReserved"), eq("account.replies"), any(SagaReply.class), any(Duration.class));
    }
}
