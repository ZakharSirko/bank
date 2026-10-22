package ua.edu.transfer.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.account.domain.FundReservation;

import java.math.BigDecimal;
import java.util.UUID;

public interface FundReservationRepository extends JpaRepository<FundReservation, UUID> {

    @Query("""
            select coalesce(sum(r.amount), 0) from FundReservation r
            where r.accountId = :accountId
              and r.status = ua.edu.transfer.account.domain.FundReservation.Status.RESERVED
            """)
    BigDecimal sumActive(@Param("accountId") UUID accountId);
}
