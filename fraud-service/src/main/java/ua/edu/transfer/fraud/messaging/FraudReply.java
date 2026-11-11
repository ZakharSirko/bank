package ua.edu.transfer.fraud.messaging;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Reply on fraud.events. transfer-service (ReplyMessage) reads {eventId, eventType, transferId, reason}; decision, score
 * and rules are extensions for diagnostics and other consumers (unknown fields are ignored there).
 * reason looks like "FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90" and ends up in Transfer.reason.
 */
public record FraudReply(
        UUID eventId,
        String eventType,
        UUID transferId,
        String reason,
        String decision,
        int score,
        List<String> rules,
        Instant occurredAt,
        // the commandId this reply answers (app.saga.causation-dedup); absent from the JSON when null
        @JsonInclude(JsonInclude.Include.NON_NULL) UUID causationId
) {
    public FraudReply(UUID eventId, String eventType, UUID transferId, String reason, String decision, int score,
                      List<String> rules, Instant occurredAt) {
        this(eventId, eventType, transferId, reason, decision, score, rules, occurredAt, null);
    }
}
