package ua.edu.transfer.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.LedgerEntry;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, Long> {

    @Query("""
            select coalesce(sum(e.amount), 0) from LedgerEntry e
            where e.accountId = :accountId
              and e.direction = ua.edu.transfer.account.domain.LedgerEntry.Direction.DEBIT
              and e.bookedAt >= :since
            """)
    BigDecimal sumDebitsSince(@Param("accountId") UUID accountId, @Param("since") Instant since);

    List<LedgerEntry> findByTransferIdOrderById(UUID transferId);

    /** Сума ще не згорнутих зарахувань рахунку (частковий індекс idx_ledger_unapplied). */
    @Query(value = "SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE account_id = :accountId AND applied_at IS NULL",
            nativeQuery = true)
    BigDecimal sumPending(@Param("accountId") UUID accountId);

    /** Незгорнуті зарахування кількох рахунків: [account_id, сума]. */
    @Query(value = """
            SELECT account_id, sum(amount) FROM ledger_entries
            WHERE account_id IN (:accountIds) AND applied_at IS NULL GROUP BY account_id
            """, nativeQuery = true)
    List<Object[]> sumPendingByAccount(@Param("accountIds") Collection<UUID> accountIds);
}
