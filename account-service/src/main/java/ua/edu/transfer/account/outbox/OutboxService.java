package ua.edu.transfer.account.outbox;

import ua.edu.transfer.common.outbox.OutboxEnqueued;
import ua.edu.transfer.common.outbox.OutboxTracing;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.account.domain.Account;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import ua.edu.transfer.common.persistence.DeferredInserts;
import java.sql.Timestamp;
import java.util.List;

@Service
public class OutboxService {

    public static final String ACCOUNT_EVENTS_TOPIC = "account.events";

    private final OutboxEventRepository repository;
    private final ObjectMapper mapper;
    private final OutboxTracing tracing;
    private final ApplicationEventPublisher events;
    /** On (app.persistence.deferred-inserts): messages inserted together before the commit. */
    private final DeferredInserts deferred;

    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper, OutboxTracing tracing,
                         ApplicationEventPublisher events, DeferredInserts deferred) {
        this.deferred = deferred;
        this.repository = repository;
        this.mapper = mapper;
        this.tracing = tracing;
        this.events = events;
    }

    private static final List<String> COLUMNS = List.of("event_id", "aggregate_type", "aggregate_id", "event_type",
            "topic", "payload", "created_at", "traceparent", "not_before");

    /**
     * MANDATORY: calling this outside the transaction of the business change throws. That is the guarantee of the
     * pattern: the event and the state change commit or roll back together.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void record(String eventType, Account account) {
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();
        AccountEventPayload payload = new AccountEventPayload(eventId, eventType, account.getId(), account.getOwnerId(),
                account.getIban(), account.getName(), account.getCurrency(), account.getStatus(), account.getDailyLimit(), now);
        enqueue(eventId, "Account", account.getId().toString(), eventType, ACCOUNT_EVENTS_TOPIC, payload);
    }

    /**
     * Any message to any topic. aggregateId becomes the Kafka record key, i.e. it picks the partition and the delivery order.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String aggregateType, String aggregateId, String eventType,
                        String topic, Object payload) {
        enqueue(eventId, aggregateType, aggregateId, eventType, topic, payload, Duration.ZERO);
    }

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
        java.util.List<Instant> found = repository.publishedAt(eventId);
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

    /**
     * @param delay the event may be published no earlier than this after the commit (artificial delay; zero: at once)
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String aggregateType, String aggregateId, String eventType,
                        String topic, Object payload, Duration delay) {
        try {
            Instant now = Instant.now();
            String json = mapper.writeValueAsString(payload);
            Instant notBefore = delay.isZero() ? null : now.plus(delay);
            if (deferred.enabled()) {
                deferred.add("outbox_events", COLUMNS, eventId, aggregateType, aggregateId, eventType, topic, json,
                        Timestamp.from(now), tracing.currentTraceparent(), notBefore == null ? null : Timestamp.from(notBefore));
            } else {
                OutboxEvent event = new OutboxEvent(eventId, aggregateType, aggregateId, eventType, topic, json, now);
                event.setTraceparent(tracing.currentTraceparent());
                if (notBefore != null) {
                    event.setNotBefore(notBefore);
                }
                repository.save(event);
            }
            // the publisher wakes up after the commit (or when the event becomes available)
            events.publishEvent(delay.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(delay));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot serialize " + eventType, exception);
        }
    }
}
