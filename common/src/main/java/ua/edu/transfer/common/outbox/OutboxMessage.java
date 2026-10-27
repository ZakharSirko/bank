package ua.edu.transfer.common.outbox;

import java.time.Instant;
import java.util.UUID;

/** A row of a service's outbox table as the publisher sees it; each service maps its own JPA entity onto this. */
public interface OutboxMessage {

    UUID getEventId();

    String getEventType();

    String getTopic();

    /** Kafka record key: all messages of one key go to one partition, and to one publisher lane, in id order. */
    String getKey();

    String getPayload();

    /** W3C traceparent of the span that wrote the message, or null when tracing was off. */
    String getTraceparent();

    /** Called inside the publishing transaction; the change is flushed with it (JPA dirty checking). */
    void markPublished(Instant at);
}
