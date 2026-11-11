package ua.edu.transfer.account.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.common.messaging.ProcessedMessageStore;

import java.util.Optional;

/**
 * Account service as a saga participant: the entry point for every account command of every saga version.
 * <ul>
 *   <li>One command, one transaction: the processed-message mark, balance, reservation, ledger booking and the reply
 *       (via the outbox) commit together or not at all.</li>
 *   <li>Rows are locked before they are checked: accounts first (in id order when there are two), then the
 *       reservation, so concurrent steps of one transfer on different accounts serialise on the reservation. In
 *       DEFERRED credit mode the beneficiary account is not locked at all (see {@link CreditSteps}).</li>
 *   <li>A business refusal (insufficient funds, inactive account, currency) is a reply, not an exception. So is an
 *       inconsistent state (debit without reservation, release after debit): DebitFailed / ReleaseFailed with a reason
 *       send the transfer to reconciliation at once instead of exhausting retries.</li>
 * </ul>
 * The steps live in {@link ReservationSteps} (source account) and {@link CreditSteps} (beneficiary, settlement).
 */
@Service
public class AccountCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandHandler.class);
    static final String CONSUMER = "account-saga";

    /** Where the result goes: a reply to the orchestrator (account.replies) or a choreography event (transfer.choreography). */
    public enum Channel { ORCHESTRATION, CHOREOGRAPHY }

    private final ProcessedMessageStore processed;
    private final ReservationSteps reservationSteps;
    private final CreditSteps creditSteps;
    private final SagaReplies replies;
    private final StateReplies stateReplies;

    public AccountCommandHandler(ProcessedMessageStore processed, ReservationSteps reservationSteps, CreditSteps creditSteps,
                                 SagaReplies replies, StateReplies stateReplies) {
        this.processed = processed;
        this.reservationSteps = reservationSteps;
        this.creditSteps = creditSteps;
        this.replies = replies;
        this.stateReplies = stateReplies;
    }

    @Transactional
    public CommandResult handle(AccountCommand command) {
        return handle(command, Channel.ORCHESTRATION);
    }

    /** The same handling (and the same safeguards) for every saga version; only the reply channel differs. */
    @Transactional
    public CommandResult handle(AccountCommand command, Channel channel) {
        Optional<SagaCommandType> type = SagaCommandType.fromWire(command.commandType());
        if (type.isEmpty()) {
            log.info("Ignoring unsupported command '{}' for transfer {}", command.commandType(), command.transferId());
            return CommandResult.of(CommandResult.Status.IGNORED);
        }
        if (!processed.markProcessed(CONSUMER, command.commandId())) {
            // an orchestrator retry: the first reply may have been lost downstream, so it is sent again (or derived)
            SagaCommandType commandType = type.get();
            boolean resent = replies.resend(command, channel, () -> stateReplies.of(commandType, command));
            log.debug("Duplicate command {}: reply {}", command.commandId(), resent ? "sent again" : "not determined");
            log.debug("Duplicate command {} ({}) for transfer {} skipped", command.commandId(), command.commandType(), command.transferId());
            return CommandResult.of(CommandResult.Status.DUPLICATE);
        }
        CommandResult result = switch (type.get()) {
            case RESERVE_FUNDS -> reservationSteps.reserve(command, channel);
            case CONFIRM_DEBIT -> reservationSteps.confirmDebit(command, channel);
            case RELEASE_FUNDS -> reservationSteps.release(command, channel);
            case CREDIT_BENEFICIARY -> creditSteps.credit(command, channel);
            case SETTLE_TRANSFER -> creditSteps.settle(command, channel);
        };
        // a successful step logs at DEBUG; a refused one (with its reason) at INFO
        if (result.reason() != null) {
            log.info("Transfer {}: {} on account {} -> {} ({})", command.transferId(), command.commandType(), command.accountId(),
                    result.reply() != null ? result.reply() : result.status(), result.reason());
        } else {
            log.debug("Transfer {}: {} on account {} -> {}", command.transferId(), command.commandType(), command.accountId(),
                    result.reply() != null ? result.reply() : result.status());
        }
        return result;
    }
}
