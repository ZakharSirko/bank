package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.AccountStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * API v2 representation: amounts are Money {amount, currency} and version is no longer part of the public contract.
 * A breaking change relative to v1.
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
