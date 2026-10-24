package ua.edu.transfer.fraud.messaging;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Подія v2 (хореографія саги переказу) у топіку transfer.choreography; контракт -
 * contracts/kafka/choreography-event.schema.json. Несе повні дані переказу, тож кожен учасник робить свій крок
 * лише з неї. Ключ запису - transferId (події одного переказу впорядковані).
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
