package ua.edu.transfer.fraud.dto;

import ua.edu.transfer.fraud.domain.BlockedAccount;

import java.time.Instant;
import java.util.UUID;

public record BlockedAccountResponse(UUID accountId, String reason, String addedBy, Instant addedAt) {

    public static BlockedAccountResponse of(BlockedAccount b) {
        return new BlockedAccountResponse(b.getAccountId(), b.getReason(), b.getAddedBy(), b.getAddedAt());
    }
}
