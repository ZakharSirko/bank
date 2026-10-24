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

    /** Ковзне вікно частоти: попередні перевірки ініціатора (індекс initiator_key, checked_at). */
    @Query("""
            select count(c) from FraudCheck c
            where c.initiatorKey = :initiator and c.checkedAt >= :since and c.transferId <> :current
            """)
    long countRecent(@Param("initiator") UUID initiator, @Param("since") Instant since, @Param("current") UUID current);

    /**
     * Ковзне вікно обсягу: сума попередніх переказів ініціатора без відхилених антифродом — ці гроші не рухались,
     * і одна відхилена спроба на 600 000 інакше «отруїла» б вікно для всіх звичайних переказів після неї.
     * Частота ({@link #countRecent}) рахує всі спроби: серія відхилених спроб сама по собі є сигналом.
     */
    @Query("""
            select coalesce(sum(c.amount), 0) from FraudCheck c
            where c.initiatorKey = :initiator and c.currency = :currency and c.checkedAt >= :since
              and c.transferId <> :current and c.decision <> ua.edu.transfer.fraud.domain.Decision.REJECT
            """)
    BigDecimal sumRecent(@Param("initiator") UUID initiator, @Param("currency") CurrencyCode currency,
                         @Param("since") Instant since, @Param("current") UUID current);
}
