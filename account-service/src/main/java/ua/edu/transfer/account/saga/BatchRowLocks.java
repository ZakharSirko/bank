package ua.edu.transfer.account.saga;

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
 * Рахунки команди: її рахунок (accountId), а для розрахунку v3 - обидва рахунки переказу.
 */
@Component
public class BatchRowLocks {

    private final AccountRepository accounts;
    private final FundReservationRepository reservations;

    public BatchRowLocks(AccountRepository accounts, FundReservationRepository reservations) {
        this.accounts = accounts;
        this.reservations = reservations;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void lockFor(Collection<AccountCommand> commands) {
        Set<UUID> accountIds = new HashSet<>();
        Set<UUID> transferIds = new HashSet<>();
        for (AccountCommand c : commands) {
            accountIds.add(c.accountId());
            if (SagaCommandType.fromWire(c.commandType()).orElse(null) == SagaCommandType.SETTLE_TRANSFER) {
                accountIds.add(c.sourceAccountId());
                accountIds.add(c.destinationAccountId());
            }
            transferIds.add(c.transferId());
        }
        accountIds.remove(null);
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
