package ua.edu.transfer.fraud.messaging;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * v2 choreography event on transfer.choreography; contract: contracts/kafka/choreography-event.schema.json. It carries
 * the whole transfer, so each participant can do its step from the event alone. Key: transferId (one transfer's events
 * stay ordered).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ChoreographyEvent(
        UUID eventId,
        String eventType,
        UUID transferId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        Money amount,
        UUID initiatorId,
        String reason,
        Instant occurredAt
) {
    public record Money(BigDecimal value, CurrencyCode currency) {
    }
}
