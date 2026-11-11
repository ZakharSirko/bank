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

@Service
public class OutboxService {

    public static final String ACCOUNT_EVENTS_TOPIC = "account.events";

    private final OutboxEventRepository repository;
    private final ObjectMapper mapper;
    private final OutboxTracing tracing;
    private final ApplicationEventPublisher events;

    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper, OutboxTracing tracing,
                         ApplicationEventPublisher events) {
        this.repository = repository;
        this.mapper = mapper;
        this.tracing = tracing;
        this.events = events;
    }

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
            OutboxEvent event = new OutboxEvent(eventId, aggregateType, aggregateId, eventType,
                    topic, mapper.writeValueAsString(payload), now);
            event.setTraceparent(tracing.currentTraceparent());
            if (!delay.isZero()) {
                event.setNotBefore(now.plus(delay));
            }
            repository.save(event);
            // the publisher wakes up after the commit (or when the event becomes available)
            events.publishEvent(delay.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(delay));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot serialize " + eventType, exception);
        }
    }
}
