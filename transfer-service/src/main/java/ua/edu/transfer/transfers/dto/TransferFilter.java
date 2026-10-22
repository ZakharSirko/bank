package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Instant;
import java.util.UUID;

/** Усі параметри необов'язкові й комбінуються через AND. Діапазон createdAt: [from, to). */
public record TransferFilter(
        UUID sourceAccountId,
        UUID destinationAccountId,
        TransferStatus status,
        CurrencyCode currency,
        Instant from,
        Instant to
) {
}
