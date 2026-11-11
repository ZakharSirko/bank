package ua.edu.transfer.transfers.outbox;

import ua.edu.transfer.common.outbox.OutboxEnqueued;
import ua.edu.transfer.common.outbox.OutboxTracing;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;
import ua.edu.transfer.common.persistence.DeferredInserts;
import java.sql.Timestamp;
import java.util.List;

@Service
public class OutboxService {

    private final OutboxEventRepository repository;
    private final ObjectMapper mapper;
    private final OutboxTracing tracing;
    private final ApplicationEventPublisher events;
    /** On (app.persistence.deferred-inserts): messages inserted together before the commit. */
    private final DeferredInserts deferred;

    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper, OutboxTracing tracing,
                         ApplicationEventPublisher events,
                         DeferredInserts deferred) {
        this.repository = repository;
        this.mapper = mapper;
        this.tracing = tracing;
        this.events = events;
        this.deferred = deferred;
    }

    /**
     * MANDATORY: calling this outside the transaction of the state change throws. That is the outbox guarantee: the transfer
     * change and the message about it commit or roll back together.
     */
    private static final List<String> COLUMNS = List.of("event_id", "message_key", "event_type", "topic", "payload",
            "created_at", "traceparent");

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String topic, String key, String eventType, Object payload) {
        try {
            String json = mapper.writeValueAsString(payload);
            Instant now = Instant.now();
            if (deferred.enabled()) {
                deferred.add("outbox_events", COLUMNS, eventId, key, eventType, topic, json, Timestamp.from(now),
                        tracing.currentTraceparent());
            } else {
                OutboxEvent event = new OutboxEvent(eventId, key, eventType, topic, json, now);
                event.setTraceparent(tracing.currentTraceparent());
                repository.save(event);
            }
            events.publishEvent(OutboxEnqueued.INSTANCE); // the publisher wakes up after the commit
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot serialize " + eventType, exception);
        }
    }
}
