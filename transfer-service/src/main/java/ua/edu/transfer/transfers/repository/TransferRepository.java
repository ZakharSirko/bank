package ua.edu.transfer.transfers.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ua.edu.transfer.transfers.domain.Transfer;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TransferRepository extends JpaRepository<Transfer, UUID>, JpaSpecificationExecutor<Transfer> {

    Optional<Transfer> findByInitiatorIdAndIdempotencyKey(UUID initiatorId, String idempotencyKey);

    /** SELECT ... FOR UPDATE: відповіді, дублікати й сканер таймаутів для одного переказу виконуються по черзі. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select t from Transfer t where t.id = :id")
    Optional<Transfer> lockById(@Param("id") UUID id);

    /**
     * SELECT ... ORDER BY id FOR UPDATE: кілька переказів одним запитом, рядки блокуються в порядку id
     * (у PostgreSQL блокування накладається на вже відсортовані рядки). Сталий порядок - без взаємоблокувань.
     */
    @Query(value = "SELECT id FROM transfers WHERE id IN (:ids) ORDER BY id FOR UPDATE", nativeQuery = true)
    List<UUID> lockAllInIdOrder(@Param("ids") Collection<UUID> ids);

    /** Ознака ризику v3: чи завершував цей ініціатор переказ цьому отримувачу раніше (частковий індекс). */
    @Query(value = """
            SELECT EXISTS (SELECT 1 FROM transfers WHERE initiator_id = :initiator AND destination_account_id = :destination
                           AND status = 'COMPLETED')
            """, nativeQuery = true)
    boolean knownRecipient(@Param("initiator") UUID initiator, @Param("destination") UUID destination);

    /** SKIP LOCKED: кілька інстансів сервісу не беруть одні й ті самі перекази. */
    @Query(value = """
            SELECT * FROM transfers
            WHERE next_retry_at IS NOT NULL AND next_retry_at <= :now
            ORDER BY next_retry_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Transfer> lockDueForRetry(@Param("now") Instant now, @Param("limit") int limit);
}
