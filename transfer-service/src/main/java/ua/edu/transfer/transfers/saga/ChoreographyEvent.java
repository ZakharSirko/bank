package ua.edu.transfer.transfers.saga;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import ua.edu.transfer.transfers.dto.MoneyDto;

import java.time.Instant;
import java.util.UUID;

/**
 * v2 choreography event on transfer.choreography; contract: contracts/kafka/choreography-event.schema.json. It carries
 * the whole transfer, so a participant does its step from the event alone, without calling other services.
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
    /** Operator rollback of a stalled v2 transfer: account-service releases the reservation (FundsReleased/ReleaseFailed). */
    public static final String RELEASE_REQUESTED = "ReleaseRequested";
}
