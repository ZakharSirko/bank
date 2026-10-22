package ua.edu.transfer.account.outbox;

import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Контракт події account.events. Баланс не включено: він мінливий і належить ledger. */
public record AccountEventPayload(
        UUID eventId,
        String eventType,
        UUID id,
        UUID ownerId,
        String iban,
        String name,
        CurrencyCode currency,
        AccountStatus status,
        BigDecimal dailyLimit,
        Instant occurredAt
) {
}