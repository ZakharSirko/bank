package ua.edu.transfer.fraud.messaging;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A command from fraud.commands; mirrors CommandMessage of transfer-service (commandType = "CheckFraud"). commandId is
 * the same in every retry: deduplication key. initiatorId may be missing in old messages; velocity is then counted per
 * source account. Unknown fields are ignored.
 */
public record FraudCommand(
        @NotNull UUID commandId,
        @NotBlank String commandType,
        @NotNull UUID transferId,
        UUID accountId,
        @NotNull UUID sourceAccountId,
        @NotNull UUID destinationAccountId,
        @NotNull @Valid Amount amount,
        int attempt,
        Instant issuedAt,
        UUID initiatorId
) {
    public static final String CHECK_FRAUD = "CheckFraud";

    public record Amount(@NotNull @Positive BigDecimal value, @NotNull CurrencyCode currency) {
    }

    /** Whose transfers are counted together (velocity, known recipients). */
    public UUID initiatorKey() {
        return initiatorId != null ? initiatorId : sourceAccountId;
    }
}
