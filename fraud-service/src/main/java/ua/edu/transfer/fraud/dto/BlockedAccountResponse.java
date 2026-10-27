package ua.edu.transfer.fraud.dto;

import ua.edu.transfer.fraud.domain.BlockedAccount;

import java.time.Instant;
import java.util.UUID;

public record BlockedAccountResponse(UUID accountId, String reason, String addedBy, Instant addedAt) {

    public static BlockedAccountResponse of(BlockedAccount blocked) {
        return new BlockedAccountResponse(blocked.getAccountId(), blocked.getReason(), blocked.getAddedBy(), blocked.getAddedAt());
    }
}
