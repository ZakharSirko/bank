package ua.edu.transfer.transfers.security;

import ua.edu.transfer.common.security.CurrentUser;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.util.UUID;

/**
 * Хто бачить переказ: працівник банку - будь-який, клієнт - лише ініційований ним.
 * Власність рахунку-відправника тут не перевіряється: цих даних у transfer-service немає.
 * Її перевіряє account-service під час ReserveFunds за initiatorId з команди (відмова NOT_ACCOUNT_OWNER).
 */
@Component("transferAccess")
public class TransferAccess {

    private final TransferRepository transfers;

    public TransferAccess(TransferRepository transfers) {
        this.transfers = transfers;
    }

    /** Для неіснуючого id повертає true, щоб контролер відповів 404. */
    public boolean canRead(UUID transferId, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        if (!CurrentUser.isClient(auth)) {
            return false;
        }
        UUID me = CurrentUser.id(auth);
        return transfers.findById(transferId).map(t -> me.equals(t.getInitiatorId())).orElse(true);
    }

    /** Фільтр за ініціатором для списку: null - без обмеження (працівник банку). */
    public UUID visibleInitiator(Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return null;
        }
        if (!CurrentUser.isClient(auth)) {
            throw new org.springframework.security.access.AccessDeniedException("CLIENT, OPERATOR or ADMIN role is required");
        }
        return CurrentUser.id(auth);
    }
}
