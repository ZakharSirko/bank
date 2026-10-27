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

@Service
public class OutboxService {

    private final OutboxEventRepository repository;
    private final ObjectMapper mapper;
    private final OutboxTracing tracing;
    private final ApplicationEventPublisher events;
    private final Duration extraLatency;

    /**
     * @param extraLatency artificial decision delay (fraud.extra-latency / FRAUD_EXTRA_LATENCY_MS), modelling slow scoring
     *                     (an ML model, an external provider). The decision commits at once and the reply only becomes
     *                     publishable later, so no consumer thread is blocked and fraud throughput is not limited by the
     *                     number of consumers. 0: no delay.
     */
    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper, OutboxTracing tracing,
                         ApplicationEventPublisher events, @Value("${fraud.extra-latency:0ms}") Duration extraLatency) {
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
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String topic, String key, String eventType, Object payload) {
        try {
            Instant now = Instant.now();
            OutboxEvent event = new OutboxEvent(eventId, key, eventType, topic, mapper.writeValueAsString(payload), now);
            event.setTraceparent(tracing.currentTraceparent());
            if (!extraLatency.isZero()) {
                event.setNotBefore(now.plus(extraLatency));
            }
            repository.save(event);
            // the publisher wakes up after the commit (or when the event becomes available)
            events.publishEvent(extraLatency.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(extraLatency));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot serialize " + eventType, exception);
        }
    }
}
