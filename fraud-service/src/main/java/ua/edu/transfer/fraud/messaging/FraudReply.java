package ua.edu.transfer.fraud.messaging;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Відповідь у fraud.events. transfer-service (ReplyMessage) читає {eventId, eventType, transferId, reason};
 * decision, score і rules - розширення для діагностики й інших споживачів (невідомі поля там ігноруються).
 * reason: "FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90" - потрапляє в Transfer.reason.
 */
public record FraudReply(
        UUID eventId,
        String eventType,
        UUID transferId,
        String reason,
        String decision,
        int score,
        List<String> rules,
        Instant occurredAt
) {
}
