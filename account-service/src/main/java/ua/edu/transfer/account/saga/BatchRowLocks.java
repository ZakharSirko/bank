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
 * Рядки, які зачепить пачка команд саги, блокуються наперед і в сталому порядку: спершу всі рахунки (у порядку id), потім
 * усі наявні резерви (у порядку id переказу) - той самий порядок «рахунки, потім резерв», що й в окремій команді.
 * Рахунки команди ({@link #accountsOf}): її рахунок, а для розрахунку v3 - обидва рахунки переказу. У режимі
 * {@link CreditMode#DEFERRED} рахунок отримувача не блокується (зарахування - лише проводка під замком резерву).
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

    /** Рахунки, рядки яких заблокує команда. */
    public Set<UUID> accountsOf(AccountCommand c) {
        Set<UUID> ids = new HashSet<>();
        SagaCommandType type = SagaCommandType.fromWire(c.commandType()).orElse(null);
        boolean deferred = creditMode == CreditMode.DEFERRED;
        if (type == SagaCommandType.SETTLE_TRANSFER) {
            ids.add(c.sourceAccountId() != null ? c.sourceAccountId() : c.accountId());
            if (!deferred) {
                ids.add(c.destinationAccountId());
            }
        } else if (!(deferred && type == SagaCommandType.CREDIT_BENEFICIARY)) {
            ids.add(c.accountId());
        }
        ids.remove(null);
        return ids;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void lockFor(Collection<AccountCommand> commands) {
        Set<UUID> accountIds = new HashSet<>();
        Set<UUID> transferIds = new HashSet<>();
        for (AccountCommand c : commands) {
            accountIds.addAll(accountsOf(c));
            transferIds.add(c.transferId());
        }
        transferIds.remove(null);
        // порядок замків задає ORDER BY запиту; множини лише прибирають повтори
        if (!accountIds.isEmpty()) {
            accounts.lockAllInIdOrder(accountIds);
        }
        if (!transferIds.isEmpty()) {
            reservations.lockAllInIdOrder(transferIds);
        }
    }
}
