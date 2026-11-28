package ua.edu.transfer.account.saga;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Orchestrator command from account.commands; mirrors CommandMessage of transfer-service.
 * commandId is deterministic (transferId + command type) and identical in every retry: deduplication key.
 * accountId is the account the operation applies to (sender for reserve, debit and release; beneficiary for credit).
 * initiatorId is the user (JWT sub) who created the transfer: a reservation is only allowed on that user's account;
 * null for transfers without an authenticated initiator (old rows, simulator). Unknown fields are ignored.
 */
public record AccountCommand(
        @NotNull UUID commandId,
        @NotBlank String commandType,
        @NotNull UUID transferId,
        @NotNull UUID accountId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        @NotNull @Valid Amount amount,
        int attempt,
        Instant issuedAt,
        UUID initiatorId
) {
    public record Amount(@NotNull @Positive BigDecimal value, @NotNull CurrencyCode currency) {
    }
}
