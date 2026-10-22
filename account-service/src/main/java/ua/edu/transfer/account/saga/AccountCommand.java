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
 * Команда оркестратора з account.commands. Дзеркало CommandMessage з transfer-service.
 * commandId детермінований (transferId + тип команди) і однаковий у всіх повторах: за ним дедуплікуємо.
 * accountId - рахунок, до якого застосовується операція (відправник для резерву, списання і зняття резерву;
 * отримувач для зарахування). initiatorId - користувач (sub з JWT), що створив переказ: резерв дозволено
 * лише з рахунку цього користувача. null - переказ без автентифікованого ініціатора (старі записи, симулятор).
 * Невідомі поля ігноруються.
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
