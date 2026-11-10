package ua.edu.transfer.common.outbox;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

/**
 * Persistence used by {@link OutboxPublisher}; implemented by each service's Spring Data repository, whose native
 * queries know the service's key column.
 */
public interface OutboxStore {

    /**
     * Transaction-scoped advisory lock "publishing lane N": one instance at a time publishes a lane, so the messages of
     * a lane (and therefore of each key) reach Kafka in id order. Other instances skip the pass instead of waiting.
     */
    boolean tryPublisherLock(int lane);

    /**
     * The next unpublished messages of a lane (hash(key) mod lanes = lane), in id order, locked FOR UPDATE SKIP LOCKED.
     * Must run inside the transaction that marks them published.
     */
    List<? extends OutboxMessage> lockNextBatch(int limit, int lanes, int lane);

    /** Marks these messages published: one UPDATE for the acknowledged prefix of a batch, not one per entity. */
    int markPublished(Collection<Long> ids, Instant at);

    /** Deletes at most limit messages published before the given time, oldest first; returns how many. */
    int deletePublishedBefore(Instant before, int limit);
}
