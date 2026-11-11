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
        String sagaMode,
        // v3 asynchronous settlement: the credit was refused by the beneficiary's shard and returned to the sender (the
        // status stays COMPLETED); null otherwise
        Instant creditReturnedAt,
        String creditReturnReason
) {
}
