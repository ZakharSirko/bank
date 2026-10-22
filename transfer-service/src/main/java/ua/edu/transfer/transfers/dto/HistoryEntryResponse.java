package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Instant;

public record HistoryEntryResponse(TransferStatus from, TransferStatus to, String reason, Instant occurredAt) {
}
