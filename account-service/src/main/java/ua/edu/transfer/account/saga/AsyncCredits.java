package ua.edu.transfer.account.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.common.messaging.PoisonRecordException;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.domain.FundReservation;
import ua.edu.transfer.account.domain.LedgerEntry;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.FundReservationRepository;
import ua.edu.transfer.account.saga.AccountCommandHandler.Channel;
import ua.edu.transfer.account.service.AccountDirectory;
import ua.edu.transfer.account.service.AccountStatusGuard;
import ua.edu.transfer.account.service.LedgerBooking;
import ua.edu.transfer.account.sharding.Shards;
import ua.edu.transfer.common.messaging.ProcessedMessageStore;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Asynchronous v3 settlement ({@link SettleMode}): the beneficiary's credit leaves the sender's transaction as a message.
 * <ol>
 *   <li><b>Sender's shard, one transaction</b> ({@link #settle}): locks the sender and the reservation, checks the
 *       beneficiary (its row when it is in this shard, else the account directory), debits the reservation, records the
 *       credit as SENT in outgoing_credits, puts a CREDIT message (account.credits, keyed by the beneficiary) in the
 *       outbox and replies Settled. Money leaves the sender's balance and enters "in transit" in one commit.</li>
 *   <li><b>Beneficiary's shard</b> ({@link #receive}): books the credit (pending in DEFERRED mode) and records it in
 *       incoming_credits, once per message (processed_messages, primary key of incoming_credits). An account that is
 *       gone, not active or in another currency by now does not take it: a RETURN message goes back to the sender's
 *       shard, which marks the credit RETURNED and books it back to the sender.</li>
 * </ol>
 * Each shard stays balanced on its own: balances + unapplied credits + SENT credits - incoming credits - deposits = 0.
 * The transfer is Settled for the orchestrator after step 1; a returned credit is visible in the transfer state
 * (account-service) and the log.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
class AsyncCredits {

    private static final Logger log = LoggerFactory.getLogger(AsyncCredits.class);
    static final String CONSUMER = "account-credit";

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final LedgerBooking booking;
    private final AccountStatusGuard statusGuard;
    private final AccountDirectory directory;
    private final SagaReplies replies;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final ProcessedMessageStore processed;
    private final JdbcTemplate jdbc;
    private final Shards shards;
    private final CreditMode creditMode;

    AsyncCredits(AccountRepository accounts, FundReservationRepository reservations, LedgerBooking booking,
                 AccountStatusGuard statusGuard, AccountDirectory directory, SagaReplies replies, OutboxService outbox,
                 TopicProperties topics, ProcessedMessageStore processed, JdbcTemplate jdbc, Shards shards,
                 @Value("${app.credits.mode:DIRECT}") CreditMode creditMode) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.booking = booking;
        this.statusGuard = statusGuard;
        this.directory = directory;
        this.replies = replies;
        this.outbox = outbox;
        this.topics = topics;
        this.processed = processed;
        this.jdbc = jdbc;
        this.shards = shards;
        this.creditMode = creditMode;
    }

    private record Beneficiary(AccountStatus status, CurrencyCode currency) {
    }

    /** Step 1, in the sender's shard. Idempotent per transfer. */
    CommandResult settle(AccountCommand command, Channel channel, UUID sourceId, UUID destinationId) {
        Optional<Account> source = accounts.lockById(sourceId);
        Optional<FundReservation> reservation = reservations.lockById(command.transferId());
        if (reservation.isPresent() && reservation.get().getStatus() == FundReservation.Status.CONFIRMED
                && creditSent(command.transferId())) {
            return replies.reply(command, channel, SagaReplyType.SETTLED, null);
        }
        if (reservation.isEmpty() || reservation.get().getStatus() != FundReservation.Status.RESERVED) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "NO_ACTIVE_RESERVATION");
        }
        FundReservation fundReservation = reservation.get();
        Optional<Beneficiary> destination = beneficiary(sourceId, destinationId);
        String refusal = destination.isEmpty() ? "BENEFICIARY_NOT_FOUND" : CreditSteps.beneficiaryRefusal(
                destination.get().status(), destination.get().currency(), fundReservation.getCurrency());
        if (refusal != null) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, refusal);
        }
        if (source.isEmpty()) {
            return replies.reply(command, channel, SagaReplyType.SETTLE_FAILED, "ACCOUNT_NOT_FOUND");
        }
        Account from = source.get();
        BigDecimal amount = fundReservation.getAmount();
        from.debitReserved(amount);
        fundReservation.confirm();
        booking.book(from, command.transferId(), LedgerEntry.Direction.DEBIT, amount, destinationId, "TRANSFER");
        jdbc.update("""
                INSERT INTO outgoing_credits (transfer_id, source_account_id, destination_account_id, amount, currency, status,
                                              created_at)
                VALUES (?, ?, ?, ?, ?, 'SENT', now())
                """, command.transferId(), sourceId, destinationId, amount, fundReservation.getCurrency().name());
        send(CreditMessage.Type.CREDIT, command.transferId(), destinationId, sourceId, amount, fundReservation.getCurrency(),
                null);
        return replies.reply(command, channel, SagaReplyType.SETTLED, null);
    }

    /** Step 2, in the shard of message.accountId(): a credit to the beneficiary, or a returned one to the sender. */
    void receive(CreditMessage message) {
        if (!processed.markProcessed(CONSUMER, message.messageId())) {
            log.debug("Duplicate {} {} for transfer {} skipped", message.type(), message.messageId(), message.transferId());
            return;
        }
        switch (message.type()) {
            case CREDIT -> credit(message);
            case RETURN -> acceptReturn(message);
        }
    }

    private void credit(CreditMessage message) {
        Optional<Account> found = lockForCredit(message.accountId());
        String refusal = CreditSteps.beneficiaryRefusal(found, message.amount().currency());
        if (refusal != null) {
            log.warn("Transfer {}: credit of {} {} to account {} returned to {} ({})", message.transferId(),
                    message.amount().value(), message.amount().currency(), message.accountId(),
                    message.counterpartyAccountId(), refusal);
            send(CreditMessage.Type.RETURN, message.transferId(), message.counterpartyAccountId(), message.accountId(),
                    message.amount().value(), message.amount().currency(), refusal);
            return;
        }
        // second guard after processed_messages (whose rows expire): one received credit per transfer
        int received = jdbc.update("""
                INSERT INTO incoming_credits (transfer_id, account_id, source_account_id, amount, currency, received_at)
                VALUES (?, ?, ?, ?, ?, now())
                ON CONFLICT (transfer_id) DO NOTHING
                """, message.transferId(), message.accountId(), message.counterpartyAccountId(), message.amount().value(),
                message.amount().currency().name());
        if (received == 0) {
            log.info("Transfer {}: credit already received, skipped", message.transferId());
            return;
        }
        book(found.get(), message);
    }

    /** In the sender's shard: the credit was not accepted, the sender gets the money back. */
    private void acceptReturn(CreditMessage message) {
        int returned = jdbc.update("UPDATE outgoing_credits SET status = 'RETURNED', returned_at = now() "
                + "WHERE transfer_id = ? AND status = 'SENT'", message.transferId());
        if (returned == 0) {
            log.warn("Transfer {}: return of a credit that is not in transit, ignored", message.transferId());
            return;
        }
        // accounts are never deleted: a missing sender is a record that cannot be applied, retrying would block the
        // partition for good; it goes to the DLT (and the claim above rolls back with the transaction)
        Account account = lockForCredit(message.accountId()).orElseThrow(() -> new PoisonRecordException(
                "Sender account " + message.accountId() + " of transfer " + message.transferId() + " not found"));
        if (account.getStatus() != AccountStatus.ACTIVE) {
            // the money must go somewhere: back to the sender's account even when it is no longer active
            log.warn("Transfer {}: returned credit booked to {} account {}", message.transferId(), account.getStatus(),
                    account.getId());
        }
        book(account, message);
        log.warn("Transfer {}: credit returned to account {} ({})", message.transferId(), account.getId(), message.reason());
        // the transfer stays COMPLETED for the orchestrator, which records that its credit came back (once: the
        // SENT -> RETURNED update above happens once; the id is deterministic). Same key as the transfer's replies.
        UUID eventId = UUID.nameUUIDFromBytes(("credit-returned:" + message.transferId()).getBytes(StandardCharsets.UTF_8));
        String type = SagaReplyType.CREDIT_RETURNED.wireName();
        outbox.enqueue(eventId, "Transfer", message.transferId().toString(), type, topics.accountReplies(),
                new SagaReply(eventId, type, message.transferId(), account.getId(), message.reason(), Instant.now()));
    }

    private Optional<Account> lockForCredit(UUID accountId) {
        if (creditMode == CreditMode.DEFERRED) {
            statusGuard.sharedForCredit(accountId); // the status checked here holds until the commit
            return accounts.findById(accountId);
        }
        return accounts.lockById(accountId);
    }

    private void book(Account account, CreditMessage message) {
        BigDecimal amount = message.amount().value();
        if (creditMode == CreditMode.DEFERRED) {
            booking.bookPendingCredit(account, message.transferId(), amount, message.counterpartyAccountId(), "TRANSFER");
        } else {
            account.credit(amount);
            booking.book(account, message.transferId(), LedgerEntry.Direction.CREDIT, amount,
                    message.counterpartyAccountId(), "TRANSFER");
        }
    }

    private void send(CreditMessage.Type type, UUID transferId, UUID accountId, UUID counterpartyId, BigDecimal amount,
                      CurrencyCode currency, String reason) {
        UUID messageId = UUID.nameUUIDFromBytes((type + ":" + transferId).getBytes(StandardCharsets.UTF_8));
        CreditMessage message = new CreditMessage(messageId, type, transferId, accountId, counterpartyId,
                new AccountCommand.Amount(amount, currency), reason, Instant.now());
        outbox.enqueue(messageId, "Account", accountId.toString(), type.name(), topics.accountCredits(), message);
    }

    private boolean creditSent(UUID transferId) {
        return Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS (SELECT 1 FROM outgoing_credits WHERE transfer_id = ?)",
                Boolean.class, transferId));
    }

    /** The beneficiary as seen from the sender's shard: its own row when it lives here, else the directory (its copy). */
    private Optional<Beneficiary> beneficiary(UUID sourceId, UUID destinationId) {
        if (shards.sameShard(sourceId, destinationId)) {
            return accounts.findById(destinationId).map(account -> new Beneficiary(account.getStatus(), account.getCurrency()));
        }
        // a directory miss (an account opened a moment ago) reads the account in its own shard
        return directory.findOrReadHome(destinationId).map(entry -> new Beneficiary(entry.status(), entry.currency()));
    }
}
