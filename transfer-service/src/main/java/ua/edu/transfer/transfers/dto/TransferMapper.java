package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;

public final class TransferMapper {

    private TransferMapper() {
    }

    public static TransferResponse toResponse(Transfer t) {
        return new TransferResponse(t.getId(), t.getSourceAccountId(), t.getDestinationAccountId(),
                new MoneyDto(t.getAmount(), t.getCurrency()), t.getDescription(), t.getStatus(), t.getReason(),
                t.getCreatedAt(), t.getUpdatedAt(), t.getInitiatorId(), t.getSagaVersion().api(), t.getCompletedAt(),
                t.getSagaMode() == null ? null : t.getSagaMode().toLowerCase());
    }

    public static HistoryEntryResponse toResponse(TransferHistory h) {
        return new HistoryEntryResponse(h.getFromStatus(), h.getToStatus(), h.getReason(), h.getOccurredAt());
    }
}
