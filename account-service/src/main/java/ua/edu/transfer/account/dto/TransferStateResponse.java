package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Стан переказу на боці account-service - для звірки оператором переказу в ACTION_REQUIRED.
 * assessment - висновок із резерву і проводок, suggestedResolution - безпечна дія (COMPLETE / ROLLBACK / NONE).
 */
public record TransferStateResponse(UUID transferId, Reservation reservation, List<Booking> ledger,
                                    String assessment, String suggestedResolution) {

    public record Reservation(UUID accountId, BigDecimal amount, CurrencyCode currency, String status) {
    }

    public record Booking(UUID accountId, String direction, BigDecimal amount, CurrencyCode currency, Instant bookedAt) {
    }
}
