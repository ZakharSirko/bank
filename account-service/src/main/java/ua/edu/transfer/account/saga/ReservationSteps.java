package ua.edu.transfer.account.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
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
    /** A missing account and someone else's account are refused alike. */
    static final String ACCOUNT_NOT_FOUND = "ACCOUNT_NOT_FOUND";
    /**
     * Refuse a reserve without the initiator (INITIATOR_REQUIRED) instead of skipping the ownership check. Every producer
     * sets it (orchestrator commands, v2 events); off by default because older tests build commands without it.
     */
    private final boolean requireInitiator;

    ReservationSteps(AccountRepository accounts, FundReservationRepository reservations, LedgerEntryRepository ledger,
                     LedgerBooking booking, SagaReplies replies,
                     @Value("${app.saga.require-initiator:false}") boolean requireInitiator) {
        this.requireInitiator = requireInitiator;
        this.accounts = accounts;
        this.reservations = reservations;
        this.ledger = ledger;
        this.booking = booking;
        this.replies = replies;
    }

    /** Holds the amount on the source account: the available balance drops, the balance does not yet. */
    CommandResult reserve(AccountCommand command, Channel channel) {
        Optional<Account> found = accounts.lockById(command.accountId());
        Optional<FundReservation> existing = reservations.findById(command.transferId());
        if (existing.isPresent()) {
            // RELEASED here means the orchestrator already cancelled the reservation (timeout) and this command is late
            return existing.get().getStatus() == FundReservation.Status.RELEASED
                    ? replies.reply(command, channel, SagaReplyType.RESERVE_FAILED, "RESERVATION_CANCELLED")
                    : replies.reply(command, channel, SagaReplyType.FUNDS_RESERVED, null);
        }
        if (found.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.RESERVE_FAILED, ACCOUNT_NOT_FOUND);
        }
        Account account = found.get();
        BigDecimal amount = command.amount().value();
        String reason = rejection(account, command, amount);
        if (reason != null) {
            return replies.reply(command, channel, SagaReplyType.RESERVE_FAILED, reason);
        }
        account.reserve(amount);
        reservations.save(FundReservation.reserved(command.transferId(), account.getId(), amount, account.getCurrency()));
        booking.evict(account.getId());
        return replies.reply(command, channel, SagaReplyType.FUNDS_RESERVED, null);
    }

    private String rejection(Account account, AccountCommand command, BigDecimal amount) {
        // ownership is checked by the data owner: transfer-service does not know whose account it is
        if (command.initiatorId() == null && requireInitiator) {
            return "INITIATOR_REQUIRED";
        }
        if (command.initiatorId() != null && !command.initiatorId().equals(account.getOwnerId())) {
            // the same answer as for an account that does not exist: the refusal (visible in the initiator's transfer)
            // must not tell whether someone else's account exists
            return ACCOUNT_NOT_FOUND;
        }
        if (account.getStatus() != AccountStatus.ACTIVE) {
            return "ACCOUNT_NOT_ACTIVE";
        }
        if (account.getCurrency() != command.amount().currency()) {
            return "CURRENCY_MISMATCH";
        }
        if (account.getAvailableBalance().compareTo(amount) < 0) {
            return "INSUFFICIENT_FUNDS";
        }
        if (account.getDailyLimit() != null) {
            Instant startOfDay = LocalDate.now(ZoneOffset.UTC).atStartOfDay().toInstant(ZoneOffset.UTC);
            BigDecimal spent = ledger.sumDebitsSince(account.getId(), startOfDay).add(reservations.sumActive(account.getId()));
            if (spent.add(amount).compareTo(account.getDailyLimit()) > 0) {
                return "DAILY_LIMIT_EXCEEDED";
            }
        }
        return null;
    }

    /** Finalises the debit: the reserved amount leaves the source account. */
    CommandResult confirmDebit(AccountCommand command, Channel channel) {
        Optional<Account> found = accounts.lockById(command.accountId());
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED) {
            return replies.reply(command, channel, SagaReplyType.DEBITED, null);
        }
        if (found.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.DEBIT_FAILED, "ACCOUNT_NOT_FOUND");
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            // Nothing to debit, but the beneficiary is already credited: no automatic fix exists, the orchestrator
            // moves the transfer to ACTION_REQUIRED (reconciliation) with this reason.
            String reason = reservation.isEmpty() ? "NO_RESERVATION" : "RESERVATION_" + reservation.get().getStatus().name();
            log.warn("Transfer {}: ConfirmDebit without active reservation ({})", command.transferId(), reason);
            return replies.reply(command, channel, SagaReplyType.DEBIT_FAILED, reason);
        }
        if (!reservation.get().isCreditClaimed()
                && !ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            // a debit without the credit would destroy money: only after Credited (or manual reconciliation)
            log.warn("Transfer {}: ConfirmDebit before the beneficiary was credited", command.transferId());
            return replies.reply(command, channel, SagaReplyType.DEBIT_FAILED, "CREDIT_NOT_BOOKED");
        }
        Account account = found.get();
        FundReservation fundReservation = reservation.get();
        account.debitReserved(fundReservation.getAmount());
        fundReservation.confirm();
        booking.book(account, command.transferId(), LedgerEntry.Direction.DEBIT, fundReservation.getAmount(),
                command.destinationAccountId(), "TRANSFER");
        return replies.reply(command, channel, SagaReplyType.DEBITED, null);
    }

    /** Compensation: releases the hold. Idempotent, and safe even when the reservation never happened. */
    CommandResult release(AccountCommand command, Channel channel) {
        Optional<Account> found = accounts.lockById(command.accountId());
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isEmpty()) {
            // the reserve has not run (lost or late command): a tombstone stops it from succeeding later
            reservations.save(FundReservation.tombstone(command.transferId(), command.accountId(),
                    command.amount().value(), command.amount().currency()));
            return replies.reply(command, channel, SagaReplyType.FUNDS_RELEASED, null);
        }
        FundReservation fundReservation = reservation.get();
        // a claimed credit (beneficiary in another shard) counts as booked: it may already be there
        if (fundReservation.getStatus() == FundReservation.Status.RESERVED && (fundReservation.isCreditClaimed()
                || ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT))) {
            // the beneficiary is credited: releasing would give the sender the money a second time
            log.warn("Transfer {}: ReleaseFunds after the beneficiary was credited", command.transferId());
            return replies.reply(command, channel, SagaReplyType.RELEASE_FAILED, "CREDIT_ALREADY_BOOKED");
        }
        switch (fundReservation.getStatus()) {
            case RESERVED -> {
                found.ifPresent(account -> {
                    account.releaseReserve(fundReservation.getAmount());
                    booking.evict(account.getId());
                });
                fundReservation.release();
            }
            case RELEASED -> { }
            case CONFIRMED -> {
                // already debited: an automatic release would double the money; only an operator can reconcile
                log.warn("Transfer {}: ReleaseFunds after debit was confirmed", command.transferId());
                return replies.reply(command, channel, SagaReplyType.RELEASE_FAILED, "DEBIT_ALREADY_CONFIRMED");
            }
        }
        return replies.reply(command, channel, SagaReplyType.FUNDS_RELEASED, null);
    }
}
