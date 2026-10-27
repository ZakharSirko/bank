package ua.edu.transfer.account.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.repository.LedgerEntryRepository;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;
import ua.edu.transfer.account.service.LedgerBooking;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Optional;

/**
 * Source-account steps: hold the amount (ReserveFunds), take it (ConfirmDebit), give it back (ReleaseFunds).
 * Each runs inside the command transaction; lock order is always account, then reservation.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class ReservationSteps {

    private static final Logger log = LoggerFactory.getLogger(ReservationSteps.class);

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;
    private final LedgerBooking booking;
    private final SagaReplies replies;

    ReservationSteps(AccountRepository accounts, FundReservationRepository reservations, LedgerEntryRepository ledger,
                     LedgerBooking booking, SagaReplies replies) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.ledger = ledger;
        this.booking = booking;
        this.replies = replies;
    }

    /** Holds the amount on the source account: the available balance drops, the balance does not yet. */
    CommandResult reserve(AccountCommand c, Channel channel) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> existing = reservations.findById(c.transferId());
        if (existing.isPresent()) {
            // RELEASED here means the orchestrator already cancelled the reservation (timeout) and this command is late
            return existing.get().getStatus() == FundReservation.Status.RELEASED
                    ? replies.reply(c, channel, SagaReplyType.RESERVE_FAILED, "RESERVATION_CANCELLED")
                    : replies.reply(c, channel, SagaReplyType.FUNDS_RESERVED, null);
        }
        if (found.isEmpty()) {
            return replies.reply(c, channel, SagaReplyType.RESERVE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account a = found.get();
        BigDecimal amount = c.amount().value();
        String reason = rejection(a, c, amount);
        if (reason != null) {
            return replies.reply(c, channel, SagaReplyType.RESERVE_FAILED, reason);
        }
        a.reserve(amount);
        reservations.save(FundReservation.reserved(c.transferId(), a.getId(), amount, a.getCurrency()));
        booking.evict(a.getId());
        return replies.reply(c, channel, SagaReplyType.FUNDS_RESERVED, null);
    }

    private String rejection(Account a, AccountCommand c, BigDecimal amount) {
        // ownership is checked by the data owner: transfer-service does not know whose account it is
        if (c.initiatorId() != null && !c.initiatorId().equals(a.getOwnerId())) {
            return "NOT_ACCOUNT_OWNER";
        }
        if (a.getStatus() != AccountStatus.ACTIVE) {
            return "ACCOUNT_NOT_ACTIVE";
        }
        if (a.getCurrency() != c.amount().currency()) {
            return "CURRENCY_MISMATCH";
        }
        if (a.getAvailableBalance().compareTo(amount) < 0) {
            return "INSUFFICIENT_FUNDS";
        }
        if (a.getDailyLimit() != null) {
            Instant startOfDay = LocalDate.now(ZoneOffset.UTC).atStartOfDay().toInstant(ZoneOffset.UTC);
            BigDecimal spent = ledger.sumDebitsSince(a.getId(), startOfDay).add(reservations.sumActive(a.getId()));
            if (spent.add(amount).compareTo(a.getDailyLimit()) > 0) {
                return "DAILY_LIMIT_EXCEEDED";
            }
        }
        return null;
    }

    /** Finalises the debit: the reserved amount leaves the source account. */
    CommandResult confirmDebit(AccountCommand c, Channel channel) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED) {
            return replies.reply(c, channel, SagaReplyType.DEBITED, null);
        }
        if (found.isEmpty()) {
            return replies.reply(c, channel, SagaReplyType.DEBIT_FAILED, "ACCOUNT_NOT_FOUND");
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            // Nothing to debit, but the beneficiary is already credited: no automatic fix exists, the orchestrator
            // moves the transfer to ACTION_REQUIRED (reconciliation) with this reason.
            String reason = reservation.isEmpty() ? "NO_RESERVATION" : "RESERVATION_" + reservation.get().getStatus().name();
            log.warn("Transfer {}: ConfirmDebit without active reservation ({})", c.transferId(), reason);
            return replies.reply(c, channel, SagaReplyType.DEBIT_FAILED, reason);
        }
        if (!ledger.hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            // a debit without the credit would destroy money: only after Credited (or manual reconciliation)
            log.warn("Transfer {}: ConfirmDebit before the beneficiary was credited", c.transferId());
            return replies.reply(c, channel, SagaReplyType.DEBIT_FAILED, "CREDIT_NOT_BOOKED");
        }
        Account a = found.get();
        FundReservation r = reservation.get();
        a.debitReserved(r.getAmount());
        r.confirm();
        booking.book(a, c.transferId(), LedgerEntry.Direction.DEBIT, r.getAmount(), c.destinationAccountId(), "TRANSFER");
        return replies.reply(c, channel, SagaReplyType.DEBITED, null);
    }

    /** Compensation: releases the hold. Idempotent, and safe even when the reservation never happened. */
    CommandResult release(AccountCommand c, Channel channel) {
        Optional<Account> found = accounts.lockById(c.accountId());
        Optional<FundReservation> reservation = reservations.lockById(c.transferId());
        if (reservation.isEmpty()) {
            // the reserve has not run (lost or late command): a tombstone stops it from succeeding later
            reservations.save(FundReservation.tombstone(c.transferId(), c.accountId(),
                    c.amount().value(), c.amount().currency()));
            return replies.reply(c, channel, SagaReplyType.FUNDS_RELEASED, null);
        }
        FundReservation r = reservation.get();
        if (r.getStatus() == FundReservation.Status.RESERVED && ledger.hasBooking(c.transferId(), LedgerEntry.Direction.CREDIT)) {
            // the beneficiary is credited: releasing would give the sender the money a second time
            log.warn("Transfer {}: ReleaseFunds after the beneficiary was credited", c.transferId());
            return replies.reply(c, channel, SagaReplyType.RELEASE_FAILED, "CREDIT_ALREADY_BOOKED");
        }
        switch (r.getStatus()) {
            case RESERVED -> {
                found.ifPresent(a -> {
                    a.releaseReserve(r.getAmount());
                    booking.evict(a.getId());
                });
                r.release();
            }
            case RELEASED -> { }
            case CONFIRMED -> {
                // already debited: an automatic release would double the money; only an operator can reconcile
                log.warn("Transfer {}: ReleaseFunds after debit was confirmed", c.transferId());
                return replies.reply(c, channel, SagaReplyType.RELEASE_FAILED, "DEBIT_ALREADY_CONFIRMED");
            }
        }
        return replies.reply(c, channel, SagaReplyType.FUNDS_RELEASED, null);
    }
}
