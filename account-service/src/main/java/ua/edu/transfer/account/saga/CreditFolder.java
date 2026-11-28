package ua.edu.transfer.account.saga;

import ua.edu.transfer.account.sharding.Shards;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.service.LedgerBooking;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Folds deferred credits (app.credits.mode=DEFERRED) into account balances: one lock per account every fold-interval-ms
 * instead of one per transfer.
 * <p>
 * A pass is one transaction: up to fold-batch accounts with unapplied bookings are locked in one query in id order
 * ({@code FOR UPDATE SKIP LOCKED}: an account held by a command batch is folded on the next pass, so folding never
 * waits and never holds anyone up for long). Each account's unapplied bookings (only committed ones are visible) are
 * applied in id order: balance += amount, and each booking gets balance_after and applied_at. The account is locked and
 * bookings are matched with {@code applied_at IS NULL} in the same transaction, so each booking is applied exactly once,
 * even with several instances. A crash before the commit applies nothing; the next pass repeats it.
 */
@Component
public class CreditFolder {

    private static final Logger log = LoggerFactory.getLogger(CreditFolder.class);
    /** Pass limit per call: accounts that are always busy must not keep the loop spinning. */
    private static final int MAX_PASSES = 1000;

    private final JdbcTemplate jdbc;
    private final AccountRepository accounts;
    private final LedgerBooking booking;
    private final TransactionTemplate tx;
    private final CreditMode mode;
    private final int batch;
    private final Shards shards;

    public CreditFolder(JdbcTemplate jdbc, AccountRepository accounts, LedgerBooking booking,
                        PlatformTransactionManager transactionManager,
                        @Value("${app.credits.mode:DIRECT}") CreditMode mode,
                        @Value("${app.credits.fold-batch:500}") int batch, Shards shards) {
        this.jdbc = jdbc;
        this.accounts = accounts;
        this.booking = booking;
        this.tx = new TransactionTemplate(transactionManager);
        this.mode = mode;
        this.batch = batch;
        this.shards = shards;
    }

    @Scheduled(fixedDelayString = "${app.credits.fold-interval-ms:100}")
    public void scheduledFold() {
        if (mode != CreditMode.DEFERRED) {
            return;
        }
        // shard by shard: one shard's database being down does not stop folding in the others
        for (int shard = 0; shard < shards.count(); shard++) {
            try {
                shards.call(shard, this::foldShard);
            } catch (RuntimeException exception) {
                log.warn("Pending credits of shard {} not folded, will retry: {}", shard, exception.toString());
            }
        }
    }

    /**
     * Folds everything that can be taken now, in every shard (also "fold everything" for tests).
     * @return number of applied bookings
     */
    public int foldAll() {
        int total = 0;
        for (int shard = 0; shard < shards.count(); shard++) {
            total += shards.call(shard, this::foldShard);
        }
        return total;
    }

    private int foldShard() {
        int total = 0;
        for (int pass = 0; pass < MAX_PASSES; pass++) {
            Integer folded = tx.execute(status -> foldOnce());
            if (folded == null || folded == 0) {
                break;
            }
            total += folded;
        }
        return total;
    }

    private int foldOnce() {
        List<UUID> candidates = jdbc.queryForList(
                "SELECT DISTINCT account_id FROM ledger_entries WHERE applied_at IS NULL ORDER BY account_id LIMIT ?",
                UUID.class, batch);
        if (candidates.isEmpty()) {
            return 0;
        }
        Timestamp now = Timestamp.from(Instant.now());
        int folded = 0;
        for (UUID accountId : accounts.lockAllInIdOrderSkipLocked(candidates)) {
            folded += fold(accountId, now);
        }
        return folded;
    }

    private int fold(UUID accountId, Timestamp now) {
        Account account = accounts.findById(accountId).orElseThrow();
        List<Object[]> entries = jdbc.query(
                "SELECT id, amount FROM ledger_entries WHERE account_id = ? AND applied_at IS NULL ORDER BY id",
                (rs, rowNum) -> new Object[]{rs.getLong(1), rs.getBigDecimal(2)}, accountId);
        if (entries.isEmpty()) {
            return 0;
        }
        BigDecimal balance = account.getBalance();
        BigDecimal sum = BigDecimal.ZERO;
        List<Object[]> updates = new ArrayList<>(entries.size());
        for (Object[] entry : entries) {
            BigDecimal amount = (BigDecimal) entry[1];
            balance = balance.add(amount);
            sum = sum.add(amount);
            updates.add(new Object[]{balance, now, entry[0]});
        }
        jdbc.batchUpdate("UPDATE ledger_entries SET balance_after = ?, applied_at = ? WHERE id = ? AND applied_at IS NULL",
                updates);
        account.credit(sum);
        booking.evict(accountId);
        return entries.size();
    }
}
