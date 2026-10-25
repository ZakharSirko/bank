package ua.edu.transfer.account.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * Транзакційний advisory-lock «публікую outbox»: у кожен момент публікує один інстанс сервісу, тож події йдуть у Kafka
     * в порядку id (порядок подій одного ключа зберігається). Інші інстанси не чекають - пропускають прохід.
     */
    @Query(value = "SELECT pg_try_advisory_xact_lock(7957555)", nativeQuery = true)
    boolean tryPublisherLock();

    /** SKIP LOCKED: кілька інстансів сервісу не беруть одні й ті самі рядки і не блокують одне одного. */
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE published_at IS NULL AND (not_before IS NULL OR not_before <= now())
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("limit") int limit);

    @Modifying
    @Query("delete from OutboxEvent e where e.publishedAt is not null and e.publishedAt < :before")
    int deletePublishedBefore(@Param("before") Instant before);
}