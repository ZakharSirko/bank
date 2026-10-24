package ua.edu.transfer.transfers.saga;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import ua.edu.transfer.transfers.dto.MoneyDto;

import java.time.Instant;
import java.util.UUID;

/**
 * Подія v2 (хореографія) у топіку transfer.choreography; контракт - contracts/kafka/choreography-event.schema.json.
 * Несе повні дані переказу: учасник робить свій крок лише з цієї події, без запитів до інших сервісів.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ChoreographyEvent(
        UUID eventId,
        String eventType,
        UUID transferId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        MoneyDto amount,
        UUID initiatorId,
        String reason,
        Instant occurredAt
) {
    public static final String TRANSFER_REQUESTED = "TransferRequested";
    public static final String REVIEW_APPROVED = "ReviewApproved";
    public static final String REVIEW_REJECTED = "ReviewRejected";
}
