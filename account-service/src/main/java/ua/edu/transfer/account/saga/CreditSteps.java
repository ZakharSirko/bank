package ua.edu.transfer.account.saga;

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
import ua.edu.transfer.account.service.AccountStatusGuard;
import ua.edu.transfer.account.service.LedgerBooking;
import ua.edu.transfer.account.sharding.Shards;
import ua.edu.transfer.common.messaging.ProcessedMessageStore;

import java.util.Collection;
import java.util.Optional;
import java.util.UUID;

/**
 * Beneficiary steps: CreditBeneficiary (v1, v2) and the atomic SettleTransfer of v3, in two modes (app.credits.mode):
 * DIRECT credits under the beneficiary's account lock; DEFERRED books a pending credit under the reservation lock only,
 * and CreditFolder later folds it into the balance, so concurrent credits to a popular account do not queue.
 * Every credit requires an active reservation of the sender, otherwise the beneficiary's money would appear from nowhere.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class CreditSteps {

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final LedgerEntryRepository ledger;
    private final LedgerBooking booking;
    private final AccountStatusGuard statusGuard;
    private final SagaReplies replies;
    private final CreditMode creditMode;
    private final SettleMode settleMode;
    private final AsyncCredits asyncCredits;
    private final ProcessedMessageStore processed;
    private final Shards shards;

    CreditSteps(AccountRepository accounts, FundReservationRepository reservations, LedgerEntryRepository ledger,
                LedgerBooking booking, AccountStatusGuard statusGuard, SagaReplies replies,
                @Value("${app.credits.mode:DIRECT}") CreditMode creditMode,
                @Value("${app.saga.settle-mode:ATOMIC}") SettleMode settleMode, AsyncCredits asyncCredits,
                ProcessedMessageStore processed, Shards shards) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.ledger = ledger;
        this.booking = booking;
        this.statusGuard = statusGuard;
        this.replies = replies;
        this.creditMode = creditMode;
        this.settleMode = settleMode;
        this.asyncCredits = asyncCredits;
        this.processed = processed;
        this.shards = shards;
    }

    /** Credits the beneficiary. Idempotent per transfer: a repeated credit (e.g. after manual completion) does not double it. */
    CommandResult credit(AccountCommand command, Channel channel) {
        if (creditMode == CreditMode.DEFERRED) {
            return creditDeferred(command, channel);
        }
        Optional<Account> found = accounts.lockById(command.accountId());
        if (ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            return replies.reply(command, channel, SagaReplyType.CREDITED, null);
        }
        if (found.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account account = found.get();
        if (account.getStatus() != AccountStatus.ACTIVE) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        if (account.getCurrency() != command.amount().currency()) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "CURRENCY_MISMATCH");
        }
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isEmpty() || reservation.get().getStatus() == FundReservation.Status.RELEASED) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "NO_ACTIVE_RESERVATION");
        }
        account.credit(command.amount().value());
        booking.book(account, command.transferId(), LedgerEntry.Direction.CREDIT, command.amount().value(),
                command.sourceAccountId(), "TRANSFER");
        return replies.reply(command, channel, SagaReplyType.CREDITED, null);
    }

    /**
     * Same checks as DIRECT, but the reservation lock comes first and is the only row lock: it makes the credit and the
     * release of the same transfer mutually exclusive. The shared advisory lock keeps the account from being closed or
     * blocked until the credit commits.
     */
    private CommandResult creditDeferred(AccountCommand command, Channel channel) {
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            return replies.reply(command, channel, SagaReplyType.CREDITED, null);
        }
        statusGuard.sharedForCredit(command.accountId());
        Optional<Account> found = accounts.findById(command.accountId());
        if (found.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account account = found.get();
        if (account.getStatus() != AccountStatus.ACTIVE) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        if (account.getCurrency() != command.amount().currency()) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "CURRENCY_MISMATCH");
        }
        if (reservation.isEmpty() || reservation.get().getStatus() == FundReservation.Status.RELEASED) {
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "NO_ACTIVE_RESERVATION");
        }
        booking.bookPendingCredit(account, command.transferId(), command.amount().value(), command.sourceAccountId(), "TRANSFER");
        return replies.reply(command, channel, SagaReplyType.CREDITED, null);
    }

    /**
     * v3 atomic settlement: credit and debit of the reservation in ONE local transaction (both accounts live here), so
     * there is no "credited but not yet debited" state and one command/reply pair replaces two. Accounts are locked in
     * id order (no deadlocks between settlements). Idempotent per transfer.
     */
    CommandResult settle(AccountCommand command, Channel channel) {
        UUID sourceId = command.sourceAccountId() != null ? command.sourceAccountId() : command.accountId();
        UUID destinationId = command.destinationAccountId();
        if (destinationId == null) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        if (settleMode == SettleMode.ASYNC_CREDIT || !shards.sameShard(sourceId, destinationId)) {
            return asyncCredits.settle(command, channel, sourceId, destinationId);
        }
        if (creditMode == CreditMode.DEFERRED) {
            return settleDeferred(command, channel, sourceId, destinationId);
        }
        boolean sourceFirst = sourceId.compareTo(destinationId) < 0;
        Optional<Account> firstLocked = accounts.lockById(sourceFirst ? sourceId : destinationId);
        Optional<Account> secondLocked = accounts.lockById(sourceFirst ? destinationId : sourceId);
        Optional<Account> source = sourceFirst ? firstLocked : secondLocked;
        Optional<Account> destination = sourceFirst ? secondLocked : firstLocked;
        // the reservation only after the account locks: read earlier, it could be stale by now
        // (a concurrent release of the same transfer held the source account)
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED
                && ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            return replies.reply(command, channel, SagaReplyType.SETTLED, null);
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "NO_ACTIVE_RESERVATION");
        }
        if (destination.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account to = destination.get();
        if (to.getStatus() != AccountStatus.ACTIVE) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        FundReservation fundReservation = reservation.get();
        if (to.getCurrency() != fundReservation.getCurrency()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "CURRENCY_MISMATCH");
        }
        if (source.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account from = source.get();
        to.credit(fundReservation.getAmount());
        booking.book(to, command.transferId(), LedgerEntry.Direction.CREDIT, fundReservation.getAmount(), from.getId(), "TRANSFER");
        from.debitReserved(fundReservation.getAmount());
        fundReservation.confirm();
        booking.book(from, command.transferId(), LedgerEntry.Direction.DEBIT, fundReservation.getAmount(), to.getId(), "TRANSFER");
        return replies.reply(command, channel, SagaReplyType.SETTLED, null);
    }

    /** DEFERRED settlement: the beneficiary is not locked, its credit is a pending booking. Locks: source account, reservation. */
    private CommandResult settleDeferred(AccountCommand command, Channel channel, UUID sourceId, UUID destinationId) {
        Optional<Account> source = accounts.lockById(sourceId);
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED
                && ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            return replies.reply(command, channel, SagaReplyType.SETTLED, null);
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "NO_ACTIVE_RESERVATION");
        }
        statusGuard.sharedForCredit(destinationId);
        Optional<Account> destination = accounts.findById(destinationId);
        if (destination.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_FOUND");
        }
        Account to = destination.get();
        if (to.getStatus() != AccountStatus.ACTIVE) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "BENEFICIARY_NOT_ACTIVE");
        }
        FundReservation fundReservation = reservation.get();
        if (to.getCurrency() != fundReservation.getCurrency()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "CURRENCY_MISMATCH");
        }
        if (source.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account from = source.get();
        booking.bookPendingCredit(to, command.transferId(), fundReservation.getAmount(), from.getId(), "TRANSFER");
        from.debitReserved(fundReservation.getAmount());
        fundReservation.confirm();
        booking.book(from, command.transferId(), LedgerEntry.Direction.DEBIT, fundReservation.getAmount(), to.getId(), "TRANSFER");
        return replies.reply(command, channel, SagaReplyType.SETTLED, null);
    }

    // ---- v1/v2 credit with the beneficiary in another shard (CrossShardCredit runs these steps in order) ----

    /** What the beneficiary's shard did: a result (committed), or a refusal (rolled back, answered by the sender's shard). */
    record DestinationOutcome(CommandResult result, String refusal) {
    }

    /**
     * Step 1, sender's shard: claims the credit on the reservation, committed before anything is booked in the other
     * shard, so the reservation cannot be released while the credit may exist. null: claimed, go on.
     */
    CommandResult claimCredit(AccountCommand command, Channel channel) {
        if (processed.isProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
            return CommandResult.of(CommandResult.Status.DUPLICATE); // refused earlier: the reply is out
        }
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isEmpty() || reservation.get().getStatus() == FundReservation.Status.RELEASED) {
            if (!processed.markProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
                return CommandResult.of(CommandResult.Status.DUPLICATE);
            }
            return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, "NO_ACTIVE_RESERVATION");
        }
        reservation.get().claimCredit();
        return null;
    }

    /** Step 2, sender's shard: the claimed reservation, locked for the rest of the command (empty: answered already). */
    Optional<FundReservation> lockClaimed(AccountCommand command) {
        if (processed.isProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
            return Optional.empty();
        }
        return reservations.lockById(command.transferId());
    }

    /**
     * Step 3, beneficiary's shard (its own transaction while the sender's shard holds the reservation): the checks and
     * booking of a local credit, and the reply. Nothing is written before the checks pass: a refusal is only returned
     * and answered by the sender's shard, which clears the claim in the same commit (so several credits can share this
     * transaction).
     */
    DestinationOutcome creditClaimed(AccountCommand command, Channel channel) {
        if (processed.isProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
            return new DestinationOutcome(CommandResult.of(CommandResult.Status.DUPLICATE), null);
        }
        if (ledger.hasBooking(command.transferId(), LedgerEntry.Direction.CREDIT)) {
            return processed.markProcessed(AccountCommandHandler.CONSUMER, command.commandId())
                    ? new DestinationOutcome(replies.reply(command, channel, SagaReplyType.CREDITED, null), null)
                    : new DestinationOutcome(CommandResult.of(CommandResult.Status.DUPLICATE), null);
        }
        Optional<Account> found;
        if (creditMode == CreditMode.DEFERRED) {
            statusGuard.sharedForCredit(command.accountId());
            found = accounts.findById(command.accountId());
        } else {
            found = accounts.lockById(command.accountId());
        }
        String refusal = found.isEmpty() ? "BENEFICIARY_NOT_FOUND"
                : found.get().getStatus() != AccountStatus.ACTIVE ? "BENEFICIARY_NOT_ACTIVE"
                : found.get().getCurrency() != command.amount().currency() ? "CURRENCY_MISMATCH" : null;
        if (refusal != null) {
            return new DestinationOutcome(null, refusal);
        }
        if (!processed.markProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
            return new DestinationOutcome(CommandResult.of(CommandResult.Status.DUPLICATE), null); // a concurrent copy won
        }
        Account account = found.get();
        if (creditMode == CreditMode.DEFERRED) {
            booking.bookPendingCredit(account, command.transferId(), command.amount().value(), command.sourceAccountId(),
                    "TRANSFER");
        } else {
            account.credit(command.amount().value());
            booking.book(account, command.transferId(), LedgerEntry.Direction.CREDIT, command.amount().value(),
                    command.sourceAccountId(), "TRANSFER");
        }
        return new DestinationOutcome(replies.reply(command, channel, SagaReplyType.CREDITED, null), null);
    }

    /** Beneficiaries of several credits in one transaction: DIRECT locks their rows up front in id order (no deadlocks). */
    void lockBeneficiaries(Collection<UUID> accountIds) {
        if (creditMode == CreditMode.DIRECT && !accountIds.isEmpty()) {
            accounts.lockAllInIdOrder(accountIds);
        }
    }

    /** Step 4, sender's shard, only after a refusal: the claim is cleared and the refusal answered in one commit. */
    CommandResult refuseClaimed(AccountCommand command, Channel channel, FundReservation reservation, String reason) {
        reservation.unclaimCredit();
        if (!processed.markProcessed(AccountCommandHandler.CONSUMER, command.commandId())) {
            return CommandResult.of(CommandResult.Status.DUPLICATE);
        }
        return replies.reply(command, channel, SagaReplyType.CREDIT_FAILED, reason);
    }
}
