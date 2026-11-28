package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * API v1 representation, flat. balance is the folded balance, pendingCredits the incoming credits not folded yet (only with
 * app.credits.mode=DEFERRED, otherwise 0); availableBalance = balance - reserved (pending credits cannot be spent).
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
