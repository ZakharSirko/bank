package ua.edu.transfer.fraud.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.fraud.domain.CurrencyCode;
import ua.edu.transfer.fraud.domain.FraudCheck;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public interface FraudCheckRepository extends JpaRepository<FraudCheck, UUID>, JpaSpecificationExecutor<FraudCheck> {

    /** Velocity window: the initiator's previous checks (index on initiator_key, checked_at). */
    @Query("""
            select count(c) from FraudCheck c
            where c.initiatorKey = :initiator and c.checkedAt >= :since and c.transferId <> :current
            """)
    long countRecent(@Param("initiator") UUID initiator, @Param("since") Instant since, @Param("current") UUID current);

    /**
     * Volume window: the sum of the initiator's previous transfers, excluding those refused by the fraud check: that money
     * never moved, and one refused attempt of 600 000 would otherwise poison the window for every ordinary transfer after it.
     * Velocity ({@link #countRecent}) counts all attempts: a series of refused attempts is a signal in itself.
     */
    @Query("""
            select coalesce(sum(c.amount), 0) from FraudCheck c
            where c.initiatorKey = :initiator and c.currency = :currency and c.checkedAt >= :since
              and c.transferId <> :current and c.decision <> ua.edu.transfer.fraud.domain.Decision.REJECT
            """)
    BigDecimal sumRecent(@Param("initiator") UUID initiator, @Param("currency") CurrencyCode currency,
                         @Param("since") Instant since, @Param("current") UUID current);

    /** Velocity and volume of the initiator's window in one query (the two rules read the same rows). */
    interface RecentWindow {
        long getAttempts();

        BigDecimal getVolume();
    }

    /** {@link #countRecent} and {@link #sumRecent} together: one index range scan instead of two. */
    @Query("""
            select count(c) as attempts,
                   coalesce(sum(case when c.currency = :currency
                                      and c.decision <> ua.edu.transfer.fraud.domain.Decision.REJECT
                                     then c.amount else null end), 0) as volume
            from FraudCheck c
            where c.initiatorKey = :initiator and c.checkedAt >= :since and c.transferId <> :current
            """)
    RecentWindow recentWindow(@Param("initiator") UUID initiator, @Param("currency") CurrencyCode currency,
                              @Param("since") Instant since, @Param("current") UUID current);
}
