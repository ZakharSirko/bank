package ua.edu.transfer.account.outbox;

import ua.edu.transfer.common.outbox.OutboxStore;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long>, OutboxStore {

    /**
     * Транзакційний advisory-lock «публікую смугу outbox»: у кожен момент смугу публікує один інстанс сервісу, тож події
     * смуги (а отже, і кожного ключа) йдуть у Kafka в порядку id. Інші інстанси не чекають - пропускають прохід.
     */
    @Query(value = "SELECT pg_try_advisory_xact_lock(7957555, :lane)", nativeQuery = true)
    @Override
    boolean tryPublisherLock(@Param("lane") int lane);

    /** Наступна пачка смуги lane: події, чий ключ hash(ключ) mod lanes = lane (усі події одного ключа - в одній смузі). */
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE published_at IS NULL AND (not_before IS NULL OR not_before <= now())
              AND mod(hashtext(aggregate_id)::bigint + 2147483648, :lanes) = :lane
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    @Override
    List<OutboxEvent> lockNextBatch(@Param("limit") int limit, @Param("lanes") int lanes, @Param("lane") int lane);

    @Modifying
    @Query("delete from OutboxEvent e where e.publishedAt is not null and e.publishedAt < :before")
    @Override
    int deletePublishedBefore(@Param("before") Instant before);
}