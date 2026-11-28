package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferHistory;

public final class TransferMapper {

    private TransferMapper() {
    }

    public static TransferResponse toResponse(Transfer transfer) {
        return new TransferResponse(transfer.getId(), transfer.getSourceAccountId(), transfer.getDestinationAccountId(),
                new MoneyDto(transfer.getAmount(), transfer.getCurrency()), transfer.getDescription(),
                        transfer.getStatus(), transfer.getReason(),
                transfer.getCreatedAt(), transfer.getUpdatedAt(), transfer.getInitiatorId(),
                        transfer.getSagaVersion().api(), transfer.getCompletedAt(),
                transfer.getSagaMode() == null ? null : transfer.getSagaMode().toLowerCase(),
                transfer.getCreditReturnedAt(), transfer.getCreditReturnReason());
    }

    public static HistoryEntryResponse toResponse(TransferHistory history) {
        return new HistoryEntryResponse(history.getFromStatus(), history.getToStatus(), history.getReason(), history.getOccurredAt());
    }
}
