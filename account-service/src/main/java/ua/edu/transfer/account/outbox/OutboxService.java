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
     * MANDATORY: виклик поза транзакцією бізнес-зміни кидає виняток. Це і є гарантія патерну:
     * запис події і зміна стану фіксуються або відкочуються разом.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void record(String eventType, Account a) {
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();
        AccountEventPayload payload = new AccountEventPayload(eventId, eventType, a.getId(), a.getOwnerId(),
                a.getIban(), a.getName(), a.getCurrency(), a.getStatus(), a.getDailyLimit(), now);
        enqueue(eventId, "Account", a.getId().toString(), eventType, ACCOUNT_EVENTS_TOPIC, payload);
    }

    /**
     * Довільне повідомлення в довільний топік. aggregateId стає ключем Kafka-запису,
     * тобто визначає партицію і порядок доставки.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String aggregateType, String aggregateId, String eventType,
                        String topic, Object payload) {
        enqueue(eventId, aggregateType, aggregateId, eventType, topic, payload, Duration.ZERO);
    }

    /** @param delay подію можна публікувати не раніше ніж через delay після коміту (штучна затримка; 0 - одразу) */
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
            // publisher прокинеться після коміту (або тоді, коли подія стане доступною)
            events.publishEvent(delay.isZero() ? OutboxEnqueued.INSTANCE : new OutboxEnqueued(delay));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize " + eventType, e);
        }
    }
}
