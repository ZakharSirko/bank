package ua.edu.transfer.history.security;

import ua.edu.transfer.common.security.CurrentUser;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Component;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.dto.TransactionResponse;

import java.util.UUID;

/**
 * Who may read history: staff any account, a client only its own. transaction-service learns the owner from the records
 * themselves (ownerId comes with the account-service event): all records of an account share one owner, so reading one
 * document by the (accountId, bookedAt) index is enough.
 */
@Component("historyAccess")
public class HistoryAccess {

    private final MongoTemplate mongo;

    public HistoryAccess(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    /**
     * An account without records: access is allowed and the answer is empty (nothing to disclose). Records without an owner
     * (events from before authorisation existed) are visible to staff only.
     */
    public boolean canReadAccount(UUID accountId, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        if (!CurrentUser.isClient(auth)) {
            return false;
        }
        Query anyRecord = Query.query(Criteria.where("accountId").is(accountId));
        anyRecord.fields().include("ownerId");
        TransactionRecord sample = mongo.findOne(anyRecord, TransactionRecord.class);
        return sample == null || CurrentUser.id(auth).equals(sample.ownerId());
    }

    public boolean canRead(TransactionResponse transaction, Authentication auth) {
        if (CurrentUser.isStaff(auth)) {
            return true;
        }
        return CurrentUser.isClient(auth) && transaction != null
                && CurrentUser.id(auth).equals(transaction.ownerId());
    }
}
