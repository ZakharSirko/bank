package ua.edu.transfer.account.saga;

import java.time.Instant;
import java.util.UUID;

/**
 * Contract of account.replies. transfer-service reads {eventId, eventType, transferId, reason}; accountId and occurredAt
 * are for diagnostics. eventId derives from commandId, so a re-sent reply is deduplicated by the orchestrator.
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
