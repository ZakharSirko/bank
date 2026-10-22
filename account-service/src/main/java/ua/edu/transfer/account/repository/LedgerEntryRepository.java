package ua.edu.transfer.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.LedgerEntry;

import java.math.BigDecimal;
import java.time.Instant;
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
}
