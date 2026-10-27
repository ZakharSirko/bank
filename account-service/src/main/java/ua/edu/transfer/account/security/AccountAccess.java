package ua.edu.transfer.account.security;

import ua.edu.transfer.common.security.CurrentUser;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.exception.AccountNotFoundException;
import ua.edu.transfer.account.service.AccountService;

import java.util.UUID;

/**
 * Правила доступу до рахунків (використовуються в @PreAuthorize). Власник береться з самого рахунку,
 * навіть якщо той прочитано з Redis: кеш за id не обходить перевірку, а ownerId незмінний,
 * тож застарілий запис кешу не може надати чужий доступ.
 */
@Component("accountAccess")
public class AccountAccess {

    private final AccountService accounts;

    public AccountAccess(AccountService accounts) {
        this.accounts = accounts;
    }

    /**
     * Працівник - будь-який рахунок; клієнт - лише свій. Для неіснуючого id повертає true,
     * щоб контролер відповів 404 (id - випадковий UUID, перебором існування не з'ясувати).
     */
    public boolean canAccess(UUID accountId, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        if (!CurrentUser.isClient(auth)) {
            return false;
        }
        try {
            return accounts.get(accountId).getOwnerId().equals(CurrentUser.id(auth));
        } catch (AccountNotFoundException notFound) {
            return true;
        }
    }

    /** Клієнт відкриває рахунок лише на себе. */
    public boolean canOpenFor(UUID ownerId, Authentication auth) {
        return CurrentUser.isStaff(auth)
                || (CurrentUser.isClient(auth) && ownerId != null && ownerId.equals(CurrentUser.id(auth)));
    }

    /** Список рахунків: працівник - з фільтром як є; клієнт - лише власні (чужий ownerId -> 403). */
    public AccountFilter restrict(AccountFilter filter, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return filter;
        }
        if (!CurrentUser.isClient(auth)) {
            throw new AccessDeniedException("CLIENT, OPERATOR or ADMIN role is required");
        }
        UUID me = CurrentUser.id(auth);
        if (filter.ownerId() != null && !filter.ownerId().equals(me)) {
            throw new AccessDeniedException("Clients can list only their own accounts");
        }
        return new AccountFilter(me, filter.status(), filter.currency(), filter.minBalance(), filter.maxBalance());
    }
}
