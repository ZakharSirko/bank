package ua.edu.transfer.account.saga;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.repository.FundReservationRepository;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

/**
 * The rows a batch of saga commands will touch are locked up front and in a stable order: all accounts (id order), then
 * all existing reservations (transfer-id order), the same "accounts, then reservation" order as a single command.
 * Accounts of a command ({@link #accountsOf}): its account, and for the v3 settlement both accounts of the transfer. In
 * {@link CreditMode#DEFERRED} the beneficiary account is not locked (a credit is just a booking under the reservation lock).
 */
@Component
public class BatchRowLocks {

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;
    private final CreditMode creditMode;

    public BatchRowLocks(AccountRepository accounts, FundReservationRepository reservations,
                         @Value("${app.credits.mode:DIRECT}") CreditMode creditMode) {
        this.accounts = accounts;
        this.reservations = reservations;
        this.creditMode = creditMode;
    }

    /** Accounts whose rows the command will lock. */
    public Set<UUID> accountsOf(AccountCommand command) {
        Set<UUID> ids = new HashSet<>();
        SagaCommandType type = SagaCommandType.fromWire(command.commandType()).orElse(null);
        boolean deferred = creditMode == CreditMode.DEFERRED;
        if (type == SagaCommandType.SETTLE_TRANSFER) {
            ids.add(command.sourceAccountId() != null ? command.sourceAccountId() : command.accountId());
            if (!deferred) {
                ids.add(command.destinationAccountId());
            }
        } else if (!(deferred && type == SagaCommandType.CREDIT_BENEFICIARY)) {
            ids.add(command.accountId());
        }
        ids.remove(null);
        return ids;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void lockFor(Collection<AccountCommand> commands) {
        Set<UUID> accountIds = new HashSet<>();
        Set<UUID> transferIds = new HashSet<>();
        for (AccountCommand command : commands) {
            accountIds.addAll(accountsOf(command));
            transferIds.add(command.transferId());
        }
        transferIds.remove(null);
        // the lock order comes from the query's ORDER BY; the sets only remove duplicates
        if (!accountIds.isEmpty()) {
            accounts.lockAllInIdOrder(accountIds);
        }
        if (!transferIds.isEmpty()) {
            reservations.lockAllInIdOrder(transferIds);
        }
    }
}
