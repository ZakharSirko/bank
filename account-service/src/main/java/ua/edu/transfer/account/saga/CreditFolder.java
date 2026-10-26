package ua.edu.transfer.account.saga;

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
 * Згортає відкладені зарахування (app.credits.mode=DEFERRED) у баланси рахунків: раз на fold-interval-ms один замок на
 * рахунок замість замка на кожен переказ.
 * <p>
 * Прохід - одна транзакція: до fold-batch рахунків з незгорнутими проводками блокуються одним запитом у порядку id
 * ({@code FOR UPDATE SKIP LOCKED}: рахунок, який зараз тримає пачка команд, згорнеться наступним проходом - згортання
 * нікого не чекає й нікого не затримує надовго). Для кожного рахунку його незгорнуті проводки (видимі - лише закомічені)
 * застосовуються в порядку id: balance += сума, кожній проводці - balance_after і applied_at. Рахунок заблоковано, а
 * проводки позначаються умовою {@code applied_at IS NULL} у тій самій транзакції, тож кожна проводка застосовується рівно
 * раз, навіть з кількома інстансами. Падіння до коміту - нічого не застосовано, наступний прохід повторить.
 */
@Component
public class CreditFolder {

    private static final Logger log = LoggerFactory.getLogger(CreditFolder.class);
    /** Межа проходів одного виклику: рахунки, які весь час зайняті, не мають крутити цикл. */
    private static final int MAX_PASSES = 1000;

    private final JdbcTemplate jdbc;
    private final AccountRepository accounts;
    private final LedgerBooking booking;
    private final TransactionTemplate tx;
    private final CreditMode mode;
    private final int batch;

    public CreditFolder(JdbcTemplate jdbc, AccountRepository accounts, LedgerBooking booking,
                        PlatformTransactionManager transactionManager,
                        @Value("${app.credits.mode:DIRECT}") CreditMode mode,
                        @Value("${app.credits.fold-batch:500}") int batch) {
        this.jdbc = jdbc;
        this.accounts = accounts;
        this.booking = booking;
        this.tx = new TransactionTemplate(transactionManager);
        this.mode = mode;
        this.batch = batch;
    }

    @Scheduled(fixedDelayString = "${app.credits.fold-interval-ms:100}")
    public void scheduledFold() {
        if (mode != CreditMode.DEFERRED) {
            return;
        }
        try {
            foldAll();
        } catch (RuntimeException e) {
            log.warn("Pending credits not folded, will retry: {}", e.toString());
        }
    }

    /** Згортає все, що зараз можна взяти (і для тестів: «згорнути все»). @return скільки проводок застосовано */
    public int foldAll() {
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
                (rs, i) -> new Object[]{rs.getLong(1), rs.getBigDecimal(2)}, accountId);
        if (entries.isEmpty()) {
            return 0;
        }
        BigDecimal balance = account.getBalance();
        BigDecimal sum = BigDecimal.ZERO;
        List<Object[]> updates = new ArrayList<>(entries.size());
        for (Object[] e : entries) {
            BigDecimal amount = (BigDecimal) e[1];
            balance = balance.add(amount);
            sum = sum.add(amount);
            updates.add(new Object[]{balance, now, e[0]});
        }
        jdbc.batchUpdate("UPDATE ledger_entries SET balance_after = ?, applied_at = ? WHERE id = ? AND applied_at IS NULL",
                updates);
        account.credit(sum);
        booking.evict(accountId);
        return entries.size();
    }
}
