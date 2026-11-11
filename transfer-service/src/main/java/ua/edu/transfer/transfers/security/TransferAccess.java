package ua.edu.transfer.transfers.security;

import ua.edu.transfer.common.security.CurrentUser;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.util.UUID;

/**
 * Who may see a transfer: staff any, a client only those it initiated. Ownership of the source account is not checked
 * here (transfer-service does not have that data): account-service checks it on ReserveFunds by the command's initiatorId
 * (refusal ACCOUNT_NOT_FOUND, the same as for a missing account, so it does not reveal that the account exists).
 */
@Component("transferAccess")
public class TransferAccess {

    private final TransferRepository transfers;

    public TransferAccess(TransferRepository transfers) {
        this.transfers = transfers;
    }

    /** Returns true for an unknown id so the controller answers 404. */
    public boolean canRead(UUID transferId, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        if (!CurrentUser.isClient(auth)) {
            return false;
        }
        UUID me = CurrentUser.id(auth);
        return transfers.findById(transferId).map(transfer -> me.equals(transfer.getInitiatorId())).orElse(true);
    }

    /** Initiator filter for lists: null means no restriction (staff). */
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
