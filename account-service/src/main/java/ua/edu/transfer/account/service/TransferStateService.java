package ua.edu.transfer.account.service;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.dto.TransferStateResponse;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;

import java.util.List;
import java.util.UUID;

/**
 * Що реально сталося з грошима переказу на боці рахунків: резерв і проводки. Для звірки оператором
 * переказу в ACTION_REQUIRED перед ручним завершенням або відкатом у transfer-service.
 */
@Service
public class TransferStateService {

    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;

    public TransferStateService(FundReservationRepository reservations, LedgerEntryRepository ledger) {
        this.reservations = reservations;
        this.ledger = ledger;
    }

    @Transactional(readOnly = true)
    public TransferStateResponse state(UUID transferId) {
        FundReservation r = reservations.findById(transferId).orElse(null);
        List<LedgerEntry> entries = ledger.findByTransferIdOrderById(transferId);
        boolean credited = entries.stream().anyMatch(e -> e.getDirection() == LedgerEntry.Direction.CREDIT);
        boolean debited = entries.stream().anyMatch(e -> e.getDirection() == LedgerEntry.Direction.DEBIT);
        FundReservation.Status status = r == null ? null : r.getStatus();

        String assessment;
        String suggestion;
        if (status == null && entries.isEmpty()) {
            assessment = "NOTHING_BOOKED";            // гроші не чіпали
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RELEASED && entries.isEmpty()) {
            assessment = "RESERVATION_RELEASED";      // резерв знято, гроші на місці
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RESERVED && entries.isEmpty()) {
            assessment = "RESERVED_ONLY";             // утримано, отримувачу не зараховано
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RESERVED && credited && !debited) {
            assessment = "CREDITED_NOT_DEBITED";      // отримувач отримав, списання не завершене
            suggestion = "COMPLETE";
        } else if (status == FundReservation.Status.CONFIRMED && credited && debited) {
            assessment = "COMPLETED";                 // гроші переміщено повністю
            suggestion = "COMPLETE";
        } else {
            assessment = "INCONSISTENT";              // автоматично не виправити: ручне коригування
            suggestion = "NONE";
        }
        TransferStateResponse.Reservation reservation = r == null ? null : new TransferStateResponse.Reservation(
                r.getAccountId(), r.getAmount(), r.getCurrency(), r.getStatus().name());
        List<TransferStateResponse.Booking> bookings = entries.stream()
                .map(e -> new TransferStateResponse.Booking(e.getAccountId(), e.getDirection().name(), e.getAmount(),
                        e.getCurrency(), e.getBookedAt()))
                .toList();
        return new TransferStateResponse(transferId, reservation, bookings, assessment, suggestion);
    }
}
