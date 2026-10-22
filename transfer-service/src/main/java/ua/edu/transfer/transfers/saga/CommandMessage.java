package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.dto.MoneyDto;

import java.time.Instant;
import java.util.UUID;

/**
 * Контракт команди (fraud.commands, account.commands).
 * commandId детермінований (transferId + тип команди) і однаковий при повторних відправках:
 * учасник дедуплікує за ним. accountId - рахунок, до якого застосовується операція.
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
        Instant issuedAt
) {
}
