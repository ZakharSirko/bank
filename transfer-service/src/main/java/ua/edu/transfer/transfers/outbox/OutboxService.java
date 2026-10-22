package ua.edu.transfer.transfers.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class OutboxService {

    private final OutboxEventRepository repository;
    private final ObjectMapper mapper;

    public OutboxService(OutboxEventRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    /**
     * MANDATORY: виклик поза транзакцією зміни стану кидає виняток. Це і є гарантія патерну Outbox:
     * зміна переказу й повідомлення про неї фіксуються або відкочуються разом.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID eventId, String topic, String key, String eventType, Object payload) {
        try {
            repository.save(new OutboxEvent(eventId, key, eventType, topic,
                    mapper.writeValueAsString(payload), Instant.now()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize " + eventType, e);
        }
    }
}
