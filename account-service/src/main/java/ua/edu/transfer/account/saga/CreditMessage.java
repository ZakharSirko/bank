package ua.edu.transfer.account.saga;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.UUID;

/**
 * account.credits: money of a settled v3 transfer on its way to an account ({@link AsyncCredits}), keyed by that account.
 * CREDIT goes to the beneficiary; RETURN brings a credit the beneficiary did not accept back to the sender.
 * messageId is deterministic (transfer + type): a redelivered or re-sent message is applied once.
 */
public record CreditMessage(
        @NotNull UUID messageId,
        @NotNull Type type,
        @NotNull UUID transferId,
        /* the account to credit: the beneficiary (CREDIT) or the sender (RETURN) */
        @NotNull UUID accountId,
        @NotNull UUID counterpartyAccountId,
        @NotNull @Valid AccountCommand.Amount amount,
        String reason,
        Instant occurredAt
) {
    public enum Type { CREDIT, RETURN }
}
