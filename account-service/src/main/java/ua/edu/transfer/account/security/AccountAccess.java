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
 * Account access rules (used from @PreAuthorize). The owner comes from the account itself, even when it was read from
 * Redis: the cache by id does not bypass the check, and ownerId never changes, so a stale entry cannot grant access.
 */
@Component("accountAccess")
public class AccountAccess {

    private final AccountService accounts;

    public AccountAccess(AccountService accounts) {
        this.accounts = accounts;
    }

    /**
     * Staff: any account; a client: only its own. Someone else's account is answered exactly like one that does not
     * exist (404, the same problem body): a client cannot tell whether an account id belongs to someone else.
     */
    public boolean canAccess(UUID accountId, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        if (!CurrentUser.isClient(auth)) {
            return false;
        }
        // a missing account throws AccountNotFoundException here as well (404)
        if (!accounts.get(accountId).getOwnerId().equals(CurrentUser.id(auth))) {
            throw new AccountNotFoundException(accountId);
        }
        return true;
    }

    /** A client opens accounts only for itself. */
    public boolean canOpenFor(UUID ownerId, Authentication auth) {
        return CurrentUser.isStaff(auth)
                || (CurrentUser.isClient(auth) && ownerId != null && ownerId.equals(CurrentUser.id(auth)));
    }

    /** Account list: staff get the filter as given; a client only its own accounts (someone else's ownerId -> 403). */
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
