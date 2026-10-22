package ua.edu.transfer.history.dto;

import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionCategory;
import ua.edu.transfer.history.domain.TransactionStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TransactionResponse(
        String id,
        UUID eventId,
        UUID transferId,
        UUID accountId,
        Direction direction,
        MoneyDto amount,
        CounterpartyDto counterparty,
        MoneyDto fee,
        TransactionCategory category,
        List<String> tags,
        Instant bookedAt,
        Instant recordedAt,
        TransactionStatus status,
        UUID ownerId
) {
}
