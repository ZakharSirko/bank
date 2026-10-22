package ua.edu.transfer.account.saga;

import java.time.Instant;
import java.util.UUID;

/**
 * Контракт відповіді в account.replies. transfer-service читає {eventId, eventType, transferId, reason};
 * accountId та occurredAt потрібні для діагностики. eventId детермінований від commandId,
 * тож повторна відправка тієї самої відповіді дедуплікується оркестратором.
 */
public record SagaReply(
        UUID eventId,
        String eventType,
        UUID transferId,
        UUID accountId,
        String reason,
        Instant occurredAt
) {
}
