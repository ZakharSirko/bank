package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.AccountStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Представлення в API v2: суми загорнуті в Money {amount, currency},
 * поле version прибрано з публічного контракту. Це breaking change відносно v1.
 */
public record AccountResponseV2(
        UUID id,
        UUID ownerId,
        String iban,
        String name,
        MoneyDto balance,
        MoneyDto pendingCredits,
        MoneyDto dailyLimit,
        AccountStatus status,
        Instant createdAt,
        Instant updatedAt
) {
}
