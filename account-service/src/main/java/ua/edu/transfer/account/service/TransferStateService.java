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
 * What actually happened to a transfer's money on the account side: reservation and bookings. Used by an operator to
 * reconcile a transfer in ACTION_REQUIRED before completing or rolling it back in transfer-service.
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
        FundReservation fundReservation = reservations.findById(transferId).orElse(null);
        List<LedgerEntry> entries = ledger.findByTransferIdOrderById(transferId);
        boolean credited = entries.stream().anyMatch(entry -> entry.getDirection() == LedgerEntry.Direction.CREDIT);
        boolean debited = entries.stream().anyMatch(entry -> entry.getDirection() == LedgerEntry.Direction.DEBIT);
        FundReservation.Status status = fundReservation == null ? null : fundReservation.getStatus();

        String assessment;
        String suggestion;
        if (status == null && entries.isEmpty()) {
            assessment = "NOTHING_BOOKED";            // money untouched
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RELEASED && entries.isEmpty()) {
            assessment = "RESERVATION_RELEASED";      // reservation released, money in place
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RESERVED && entries.isEmpty()) {
            assessment = "RESERVED_ONLY";             // held, beneficiary not credited
            suggestion = "ROLLBACK";
        } else if (status == FundReservation.Status.RESERVED && credited && !debited) {
            assessment = "CREDITED_NOT_DEBITED";      // beneficiary credited, debit not finished
            suggestion = "COMPLETE";
        } else if (status == FundReservation.Status.CONFIRMED && credited && debited) {
            assessment = "COMPLETED";                 // money fully moved
            suggestion = "COMPLETE";
        } else {
            assessment = "INCONSISTENT";              // no automatic fix: manual correction
            suggestion = "NONE";
        }
        TransferStateResponse.Reservation reservation = fundReservation == null ? null : new TransferStateResponse.Reservation(
                fundReservation.getAccountId(), fundReservation.getAmount(), fundReservation.getCurrency(),
                        fundReservation.getStatus().name());
        List<TransferStateResponse.Booking> bookings = entries.stream()
                .map(entry -> new TransferStateResponse.Booking(entry.getAccountId(), entry.getDirection().name(), entry.getAmount(),
                        entry.getCurrency(), entry.getBookedAt()))
                .toList();
        return new TransferStateResponse(transferId, reservation, bookings, assessment, suggestion);
    }
}
