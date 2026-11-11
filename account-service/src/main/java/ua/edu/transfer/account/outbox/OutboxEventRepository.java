package ua.edu.transfer.account.outbox;

import ua.edu.transfer.common.outbox.OutboxStore;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.UUID;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long>, OutboxStore {

    /**
     * Transaction-scoped advisory lock "publishing outbox lane N": one instance at a time publishes a lane, so the events
     * of a lane (and therefore of each key) reach Kafka in id order. Other instances skip the pass instead of waiting.
     */
    @Query(value = "SELECT pg_try_advisory_xact_lock(7957555, :lane)", nativeQuery = true)
    @Override
    boolean tryPublisherLock(@Param("lane") int lane);

    /** Next batch of a lane: events with hash(key) mod lanes = lane (all events of a key share a lane). */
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

    /** When a message was published: empty when it is not in the outbox (any more), null value while pending. */
    @Query(value = "SELECT published_at FROM outbox_events WHERE event_id = :eventId", nativeQuery = true)
    java.util.List<Instant> publishedAt(@Param("eventId") UUID eventId);

    /** Publishes a message again (a duplicate command whose reply was lost downstream). */
    @Modifying
    @Query(value = "UPDATE outbox_events SET published_at = NULL WHERE event_id = :eventId", nativeQuery = true)
    int republish(@Param("eventId") UUID eventId);

    @Modifying
    @Query("update OutboxEvent e set e.publishedAt = :at where e.id in :ids")
    @Override
    int markPublished(@Param("ids") Collection<Long> ids, @Param("at") Instant at);

    @Modifying
    @Query(value = """
            DELETE FROM outbox_events WHERE id IN (
                SELECT id FROM outbox_events WHERE published_at < :before ORDER BY id LIMIT :limit)
            """, nativeQuery = true)
    @Override
    int deletePublishedBefore(@Param("before") Instant before, @Param("limit") int limit);
}