package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.domain.TransferStatus;
import ua.edu.transfer.transfers.dto.MoneyDto;

import java.time.Instant;
import java.util.UUID;

/** Contract of transfer.events, for history, notifications and monitoring. */
public record TransferEventMessage(
        UUID eventId,
        String eventType,
        UUID transferId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        MoneyDto amount,
        TransferStatus status,
        String reason,
        Instant occurredAt,
        UUID initiatorId
) {
}
