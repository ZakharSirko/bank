package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Представлення ресурсу в API v1: пласка структура. balance - згорнутий баланс, pendingCredits - вхідні зарахування, ще не
 * згорнуті в нього (лише app.credits.mode=DEFERRED, інакше 0); availableBalance = balance − reserved (незгорнуті
 * зарахування витратити не можна).
 */
public record AccountResponse(
        UUID id,
        UUID ownerId,
        String iban,
        String name,
        CurrencyCode currency,
        BigDecimal balance,
        BigDecimal reserved,
        BigDecimal availableBalance,
        BigDecimal dailyLimit,
        AccountStatus status,
        Instant createdAt,
        Instant updatedAt,
        Long version,
        BigDecimal pendingCredits
) {
}
