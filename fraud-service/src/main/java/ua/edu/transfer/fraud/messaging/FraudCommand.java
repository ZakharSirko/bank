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
 * Команда з fraud.commands - дзеркало CommandMessage з transfer-service (commandType = "CheckFraud").
 * commandId однаковий у всіх повторах команди: за ним дедуплікуємо. initiatorId може бути відсутнім
 * у старих повідомленнях - тоді частота рахується за рахунком-відправником. Невідомі поля ігноруються.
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

    /** Чиї перекази рахуємо разом (частота, відомі отримувачі). */
    public UUID initiatorKey() {
        return initiatorId != null ? initiatorId : sourceAccountId;
    }
}
