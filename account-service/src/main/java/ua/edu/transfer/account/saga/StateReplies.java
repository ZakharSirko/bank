package ua.edu.transfer.account.saga;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;

import java.util.Optional;

/**
 * The reply a step already gave, read back from the state it left - for a duplicate command whose original reply is
 * no longer in the outbox (purged after its retention). Only answers the state determines without doubt: a successful
 * step leaves a trace (a reservation, a booking, an outgoing credit), a refusal leaves none and its reason is unknown,
 * so refusals get no answer (as before).
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class StateReplies {

    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;
    private final JdbcTemplate jdbc;

    StateReplies(FundReservationRepository reservations, LedgerEntryRepository ledger, JdbcTemplate jdbc) {
        this.reservations = reservations;
        this.ledger = ledger;
        this.jdbc = jdbc;
    }

    Optional<SagaReplyType> of(SagaCommandType type, AccountCommand command) {
        Optional<FundReservation.Status> reservation = reservations.findById(command.transferId())
                .map(FundReservation::getStatus);
        boolean credited = ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT);
        SagaReplyType reply = switch (type) {
            // RESERVED or CONFIRMED rows come only from a successful reserve (a release before it leaves RELEASED)
            case RESERVE_FUNDS -> reservation.filter(status -> status != FundReservation.Status.RELEASED)
                    .map(status -> SagaReplyType.FUNDS_RESERVED).orElse(null);
            case CONFIRM_DEBIT -> reservation.filter(status -> status == FundReservation.Status.CONFIRMED)
                    .filter(status -> ledger.hasBooking(command.transferId(), LedgerEntry.Direction.DEBIT))
                    .map(status -> SagaReplyType.DEBITED).orElse(null);
            case RELEASE_FUNDS -> reservation.filter(status -> status == FundReservation.Status.RELEASED)
                    .map(status -> SagaReplyType.FUNDS_RELEASED).orElse(null);
            case CREDIT_BENEFICIARY -> credited ? SagaReplyType.CREDITED : null;
            case SETTLE_TRANSFER -> reservation.filter(status -> status == FundReservation.Status.CONFIRMED)
                    .filter(status -> credited || creditSent(command))
                    .map(status -> SagaReplyType.SETTLED).orElse(null);
        };
        return Optional.ofNullable(reply);
    }

    private boolean creditSent(AccountCommand command) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM outgoing_credits WHERE transfer_id = ?)", Boolean.class, command.transferId()));
    }
}
