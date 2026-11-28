package ua.edu.transfer.account.saga;

import java.time.Instant;
import java.util.UUID;
import com.fasterxml.jackson.annotation.JsonInclude;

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
        Instant occurredAt,
        // the commandId this reply answers; absent from the JSON when null (notices such as CreditReturned)
        @JsonInclude(JsonInclude.Include.NON_NULL) UUID causationId
) {
    public SagaReply(UUID eventId, String eventType, UUID transferId, UUID accountId, String reason, Instant occurredAt) {
        this(eventId, eventType, transferId, accountId, reason, occurredAt, null);
    }
}
