package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.dto.TransferStateResponse;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Comparator;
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
    private final Shards shards;
    private final TransactionTemplate readOnly;
    private final JdbcTemplate jdbc;

    public TransferStateService(FundReservationRepository reservations, LedgerEntryRepository ledger, Shards shards,
                                PlatformTransactionManager transactionManager, JdbcTemplate jdbc) {
        this.reservations = reservations;
        this.ledger = ledger;
        this.shards = shards;
        this.readOnly = new TransactionTemplate(transactionManager);
        this.readOnly.setReadOnly(true);
        this.jdbc = jdbc;
    }

    /** One shard's part of the transfer: the reservation (sender's shard), bookings, an asynchronous credit's state. */
    private record Part(FundReservation reservation, List<LedgerEntry> entries, String outgoingCredit) {
    }

    /** With sharding the parts are read from every shard (sender and beneficiary may live in different ones). */
    public TransferStateResponse state(UUID transferId) {
        FundReservation fundReservation = null;
        List<LedgerEntry> entries = new ArrayList<>();
        String outgoingCredit = null;
        for (int shard = 0; shard < shards.count(); shard++) {
            Part part = shards.call(shard, () -> readOnly.execute(transaction -> new Part(
                    reservations.findById(transferId).orElse(null), ledger.findByTransferIdOrderById(transferId),
                    jdbc.query("SELECT status FROM outgoing_credits WHERE transfer_id = ?",
                            (rs, rowNum) -> rs.getString(1), transferId).stream().findFirst().orElse(null))));
            fundReservation = part.reservation() != null ? part.reservation() : fundReservation;
            entries.addAll(part.entries());
            outgoingCredit = part.outgoingCredit() != null ? part.outgoingCredit() : outgoingCredit;
        }
        if (shards.count() > 1) {
            entries.sort(Comparator.comparing(LedgerEntry::getBookedAt));
        }
        boolean credited = entries.stream().anyMatch(entry -> entry.getDirection() == LedgerEntry.Direction.CREDIT);
        boolean debited = entries.stream().anyMatch(entry -> entry.getDirection() == LedgerEntry.Direction.DEBIT);
        FundReservation.Status status = fundReservation == null ? null : fundReservation.getStatus();

        String assessment;
        String suggestion;
        if ("RETURNED".equals(outgoingCredit)) {
            assessment = "CREDIT_RETURNED";           // v3 asynchronous credit not accepted, money back with the sender
            suggestion = "NONE";
        } else if (status == FundReservation.Status.RESERVED && entries.isEmpty() && fundReservation.isCreditClaimed()) {
            assessment = "CREDIT_IN_FLIGHT";          // credit on another shard started: redeliver it, do not release
            suggestion = "NONE";
        } else if (status == null && entries.isEmpty()) {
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
