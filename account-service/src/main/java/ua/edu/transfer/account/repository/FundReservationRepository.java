package ua.edu.transfer.account.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.FundReservation;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface FundReservationRepository extends JpaRepository<FundReservation, UUID> {

    /**
     * SELECT ... FOR UPDATE. Резерв - спільний стан кроків одного переказу, що блокують РІЗНІ рахунки (зарахування -
     * рахунок отримувача, зняття резерву - відправника): лише замок самого резерву робить їхні перевірки взаємовиключними.
     * Порядок замків у всіх кроках: рахунок(и), потім резерв.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from FundReservation r where r.transferId = :id")
    Optional<FundReservation> lockById(@Param("id") UUID id);

    /** Резерви пачки команд одним запитом у порядку id переказу (після рахунків пачки). Відсутні рядки пропускаються. */
    @Query(value = "SELECT transfer_id FROM fund_reservations WHERE transfer_id IN (:ids) ORDER BY transfer_id FOR UPDATE",
            nativeQuery = true)
    List<UUID> lockAllInIdOrder(@Param("ids") Collection<UUID> ids);

    @Query("""
            select coalesce(sum(r.amount), 0) from FundReservation r
            where r.accountId = :accountId
              and r.status = ua.edu.transfer.account.domain.FundReservation.Status.RESERVED
            """)
    BigDecimal sumActive(@Param("accountId") UUID accountId);
}
