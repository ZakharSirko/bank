package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Instant;
import java.util.UUID;

public record TransferResponse(
        UUID id,
        UUID sourceAccountId,
        UUID destinationAccountId,
        MoneyDto amount,
        String description,
        TransferStatus status,
        String reason,
        Instant createdAt,
        Instant updatedAt,
        UUID initiatorId,
        String sagaVersion,
        Instant completedAt,
        String sagaMode
) {
}
