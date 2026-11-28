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
     * SELECT ... FOR UPDATE. The reservation is the shared state of the steps of one transfer that lock DIFFERENT accounts
     * (credit: beneficiary, release: sender); only its own lock makes their checks mutually exclusive.
     * Lock order in every step: account(s), then the reservation.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from FundReservation r where r.transferId = :id")
    Optional<FundReservation> lockById(@Param("id") UUID id);

    /**
     * Reservations of a command batch in one query, in transfer-id order (after the batch's accounts). Missing rows are skipped.
     */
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
