package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.dto.MoneyDto;

import java.time.Instant;
import java.util.UUID;

/**
 * Command contract (fraud.commands, account.commands). commandId is deterministic (transferId + command type) and
 * identical on re-sends: the participant deduplicates by it. accountId is the account the operation applies to.
 * initiatorId is the user who created the transfer: account-service checks that the reservation is made from that user's
 * account (refusal NOT_ACCOUNT_OWNER).
 */
public record CommandMessage(
        UUID commandId,
        String commandType,
        UUID transferId,
        UUID accountId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        MoneyDto amount,
        int attempt,
        Instant issuedAt,
        UUID initiatorId
) {
}
