package ua.edu.transfer.account.outbox;

import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Contract of account.events. The balance is left out: it is volatile and belongs to the ledger. */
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