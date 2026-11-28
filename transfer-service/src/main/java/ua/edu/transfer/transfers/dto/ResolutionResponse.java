package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.TransferResolution;

import java.time.Instant;
import java.util.UUID;

public record ResolutionResponse(Long id, UUID transferId, TransferResolution.Action action, UUID operatorId,
                                 String comment, String fromReason, Instant createdAt) {

    public static ResolutionResponse of(TransferResolution resolution) {
        return new ResolutionResponse(resolution.getId(), resolution.getTransferId(), resolution.getAction(),
                resolution.getOperatorId(), resolution.getComment(), resolution.getFromReason(), resolution.getCreatedAt());
    }
}
