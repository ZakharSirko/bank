package ua.edu.transfer.fraud.messaging;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.fraud.repository.KnownRecipientStore;

import java.time.Instant;
import java.util.UUID;

/**
 * Learns from saga outcomes: after TransferCompleted (transfer.events) the beneficiary becomes "known" to the initiator,
 * and NEW_RECIPIENT no longer fires for it. Idempotent by nature.
 */
@Component
public class TransferEventListener {

    private static final Logger log = LoggerFactory.getLogger(TransferEventListener.class);
    static final String COMPLETED = "TransferCompleted";

    @JsonIgnoreProperties(ignoreUnknown = true)
    record TransferEvent(UUID eventId, String eventType, UUID transferId, UUID sourceAccountId,
                         UUID destinationAccountId, UUID initiatorId, Instant occurredAt) {
    }

    private final KnownRecipientStore recipients;
    private final ObjectMapper mapper;

    public TransferEventListener(KnownRecipientStore recipients, ObjectMapper mapper) {
        this.recipients = recipients;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${app.kafka.topics.transfer-events}",
            autoStartup = "${app.kafka.listeners.enabled:true}",
            concurrency = "${app.kafka.listener-concurrency.transfer-events:${spring.kafka.listener.concurrency:8}}")
    public void onTransferEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        TransferEvent event = mapper.readValue(record.value(), TransferEvent.class);
        if (!COMPLETED.equals(event.eventType()) || event.sourceAccountId() == null || event.destinationAccountId() == null) {
            return;
        }
        UUID initiator = event.initiatorId() != null ? event.initiatorId() : event.sourceAccountId();
        Instant at = event.occurredAt() != null ? event.occurredAt() : Instant.now();
        if (recipients.remember(initiator, event.destinationAccountId(), at)) {
            log.debug("Recipient {} is now known for initiator {}", event.destinationAccountId(), initiator);
        }
    }
}
