package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.sharding.Shards;

import java.util.UUID;

/**
 * IBANs unique across shards. Without sharding the UNIQUE constraint of accounts.iban is enough. With sharding an IBAN is
 * first registered in its own shard (hash of the IBAN) and only then used for the account: a collision is detected
 * there, whichever shards the two accounts are in. A registered IBAN whose account then fails to be created stays
 * burned (harmless: it is never handed out again).
 */
@Component
public class IbanRegistry {

    private static final int ATTEMPTS = 5;

    private final Shards shards;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public IbanRegistry(Shards shards, JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        this.shards = shards;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
    }

    /** A new IBAN for the account, registered (with sharding) before the account itself is written. */
    public String reserve(UUID accountId) {
        if (!shards.enabled()) {
            return IbanGenerator.next();
        }
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            String iban = IbanGenerator.next();
            Integer inserted = shards.call(shards.ofKey(iban), () -> tx.execute(status -> jdbc.update(
                    "INSERT INTO iban_registry (iban, account_id, created_at) VALUES (?, ?, now()) ON CONFLICT DO NOTHING",
                    iban, accountId)));
            if (inserted != null && inserted == 1) {
                return iban;
            }
        }
        throw new IllegalStateException("No free IBAN after " + ATTEMPTS + " attempts");
    }
}
