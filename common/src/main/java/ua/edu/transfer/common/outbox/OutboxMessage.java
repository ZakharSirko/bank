package ua.edu.transfer.common.outbox;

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

    /** Row id: the acknowledged messages of a batch are marked published by id, in one statement. */
    Long getId();
}
