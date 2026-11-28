package ua.edu.transfer.account.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * A deferred credit (app.credits.mode=DEFERRED) does not lock the beneficiary's row, so it checks the account status
 * (active, currency) with a plain read. To keep the account from being closed or blocked between that check and the
 * credit's commit, both sides take an advisory lock on the account until the end of the transaction: credits a shared
 * one (credits to the same account do not wait for each other), status changes an exclusive one (waits for credits in
 * flight; later credits see the new status).
 * <p>
 * Lock order: rows first (accounts, reservations), then the advisory lock, both in command batches and in status
 * changes, so there are no wait cycles.
 */
@Component
public class AccountStatusGuard {

    private static final ResultSetExtractor<Void> IGNORE = rs -> null;

    private final JdbcTemplate jdbc;

    public AccountStatusGuard(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void sharedForCredit(UUID accountId) {
        jdbc.query("SELECT pg_advisory_xact_lock_shared(hashtextextended(?, 0))", IGNORE, accountId.toString());
    }

    /**
     * The credit of a transfer whose beneficiary is in another shard (v1/v2): serialises concurrent copies of that
     * step on the sender's shard. An advisory lock is not WAL-logged, unlike a row lock, so a step that only holds it
     * commits without a WAL flush.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void exclusiveForCrossShardCredit(UUID transferId) {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", IGNORE, "cross-shard-credit:" + transferId);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void exclusiveForStatusChange(UUID accountId) {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", IGNORE, accountId.toString());
    }
}
