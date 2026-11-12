package ua.edu.transfer.fraud.outbox;

import ua.edu.transfer.common.outbox.OutboxEnqueued;
import ua.edu.transfer.common.outbox.OutboxTracing;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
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
    private final Duration extraLatency;

    /**
     * @param extraLatency artificial decision delay (fraud.extra-latency / FRAUD_EXTRA_LATENCY_MS), modelling slow scoring
     *                     (an ML model, an external provider). The decision commits at once and the reply only becomes
     *                     publishable later, so no consumer thread is blocked and fraud throughput is not limited by the
     *                     number of consumers. 0: no delay.
     */
    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper, OutboxTracing tracing,
                         ApplicationEventPublisher events, @Value("${fraud.extra-latency:0ms}") Duration extraLatency,
                         DeferredInserts deferred) {
        this.deferred = deferred;
        this.repository = repository;
        this.mapper = mapper;
        this.tracing = tracing;
        this.events = events;
        this.extraLatency = extraLatency;
    }

    /**
     * MANDATORY: calling this outside the transaction of the state change throws. That is the outbox guarantee: the check
     * result and the reply about it commit or roll back together.
     */
    private static final List<String> COLUMNS = List.of("event_id", "message_key", "event_type", "topic", "payload",
            "created_at", "traceparent", "not_before");

    /** A message in the outbox: still pending, published at a time, or gone (purged / never written). */
    public enum Presence { PENDING, PUBLISHED, GONE }

    /**
     * Sends an already written message again if it was published before {@code publishedBefore}: it is marked
     * unpublished and goes out with the next pass (same event id, so consumers that already have it skip it). A message
     * still pending or published since then is left alone (it is on its way).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Presence republishIfOlder(UUID eventId, Instant publishedBefore) {
        if (deferred.pending("outbox_events", row -> eventId.equals(row[0]))) {
            return Presence.PENDING; // written by this transaction, inserted at its commit
        }
        List<Instant> found = repository.publishedAt(eventId);
        if (found.isEmpty()) {
            return Presence.GONE;
        }
        Instant publishedAt = found.get(0);
        if (publishedAt == null) {
            return Presence.PENDING;
        }
        if (publishedAt.isBefore(publishedBefore)) {
            repository.republish(eventId);
            events.publishEvent(OutboxEnqueued.INSTANCE);
        }
        return Presence.PUBLISHED;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String topic, String key, String eventType, Object payload) {
        try {
            Instant now = Instant.now();
            String json = mapper.writeValueAsString(payload);
            Instant notBefore = extraLatency.isZero() ? null : now.plus(extraLatency);
            if (deferred.enabled()) {
                deferred.add("outbox_events", COLUMNS, eventId, key, eventType, topic, json, Timestamp.from(now),
                        tracing.currentTraceparent(), notBefore == null ? null : Timestamp.from(notBefore));
            } else {
                OutboxEvent event = new OutboxEvent(eventId, key, eventType, topic, json, now);
                event.setTraceparent(tracing.currentTraceparent());
                if (notBefore != null) {
                    event.setNotBefore(notBefore);
                }
                repository.save(event);
            }
            // the publisher wakes up after the commit (or when the event becomes available)
            events.publishEvent(extraLatency.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(extraLatency));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot serialize " + eventType, exception);
        }
    }
}
