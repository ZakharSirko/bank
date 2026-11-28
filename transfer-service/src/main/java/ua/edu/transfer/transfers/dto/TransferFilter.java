package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Instant;
import java.util.UUID;

/** All parameters are optional and combined with AND. createdAt range: [from, to). */
public record TransferFilter(
        UUID sourceAccountId,
        UUID destinationAccountId,
        TransferStatus status,
        CurrencyCode currency,
        Instant from,
        Instant to
) {
}
