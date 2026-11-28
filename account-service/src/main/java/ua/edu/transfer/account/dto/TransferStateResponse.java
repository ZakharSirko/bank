package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * What account-service knows about a transfer, for an operator reconciling one in ACTION_REQUIRED.
 * assessment is derived from the reservation and bookings; suggestedResolution is the safe action (COMPLETE / ROLLBACK / NONE).
 */
public record TransferStateResponse(UUID transferId, Reservation reservation, List<Booking> ledger,
                                    String assessment, String suggestedResolution) {

    public record Reservation(UUID accountId, BigDecimal amount, CurrencyCode currency, String status) {
    }

    public record Booking(UUID accountId, String direction, BigDecimal amount, CurrencyCode currency, Instant bookedAt) {
    }
}
