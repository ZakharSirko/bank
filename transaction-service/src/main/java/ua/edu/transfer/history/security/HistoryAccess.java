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
 * Хто читає історію: працівник банку - будь-який рахунок, клієнт - лише свій. Власника transaction-service
 * дізнається з самих записів (ownerId приходить у події від account-service): усі записи рахунку мають
 * одного власника, тож досить прочитати один документ за індексом (accountId, bookedAt).
 */
@Component("historyAccess")
public class HistoryAccess {

    private final MongoTemplate mongo;

    public HistoryAccess(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    /**
     * Рахунок без жодного запису: доступ дозволено, відповідь буде порожньою (розкривати нічого).
     * Записи без власника (події до появи авторизації) клієнтам недоступні, лише працівникам.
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
