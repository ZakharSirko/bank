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
     * @param extraLatency штучна затримка рішення (fraud.extra-latency, змінна FRAUD_EXTRA_LATENCY_MS): модель повільного
     *                     скорингу (виклик ML-моделі, зовнішній провайдер). Рішення фіксується одразу, а відповідь стає
     *                     доступною для публікації пізніше; потоки обробки при цьому не блокуються, тож пропускна здатність
     *                     антифроду не обмежується кількістю споживачів. 0 - без затримки.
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
     * MANDATORY: виклик поза транзакцією зміни стану кидає виняток. Це і є гарантія патерну Outbox:
     * результат перевірки й відповідь про нього фіксуються або відкочуються разом.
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
            // publisher прокинеться після коміту (або тоді, коли подія стане доступною)
            events.publishEvent(extraLatency.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(extraLatency));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize " + eventType, e);
        }
    }
}
