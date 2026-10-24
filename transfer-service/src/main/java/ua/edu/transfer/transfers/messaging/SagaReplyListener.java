package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.saga.ChoreographyEvent;
import ua.edu.transfer.transfers.saga.HandleResult;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;

import java.util.Optional;
import java.util.Set;

/**
 * Споживач відповідей учасників. At-least-once: офсет комітиться після повернення методу;
 * повторна доставка безпечна завдяки таблиці processed_messages та охоронцям станів у SagaTransitions.
 */
@Component
public class SagaReplyListener {

    private static final Logger log = LoggerFactory.getLogger(SagaReplyListener.class);

    private final TransferSagaService saga;
    private final ObjectMapper mapper;
    private final Validator validator;

    public SagaReplyListener(TransferSagaService saga, ObjectMapper mapper, Validator validator) {
        this.saga = saga;
        this.mapper = mapper;
        this.validator = validator;
    }

    @KafkaListener(topics = "${app.kafka.topics.fraud-events}")
    public void onFraudEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        process(record);
    }

    @KafkaListener(topics = "${app.kafka.topics.account-replies}")
    public void onAccountReply(ConsumerRecord<String, String> record) throws JsonProcessingException {
        process(record);
    }

    /** v2: події учасників хореографії (свої події transfer-service - TransferRequested, Review* - пропускаються). */
    @KafkaListener(topics = "${app.kafka.topics.choreography}")
    public void onChoreographyEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent event = mapper.readValue(record.value(), ChoreographyEvent.class);
        if (event.eventId() == null || event.transferId() == null || event.eventType() == null) {
            throw new IllegalArgumentException("Choreography event without eventId/transferId/eventType"); // -> DLT
        }
        Optional<SagaMessageType> type = SagaMessageType.fromParticipantWire(event.eventType());
        if (type.isEmpty()) {
            return; // TransferRequested, ReviewApproved, ReviewRejected - наші власні події
        }
        HandleResult result = saga.handleChoreography(event.eventId(), event.transferId(), type.get(), event.reason());
        log.debug("{} {} for transfer {} -> {}", record.topic(), event.eventType(), event.transferId(), result);
    }

    private void process(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ReplyMessage message = mapper.readValue(record.value(), ReplyMessage.class);

        Set<ConstraintViolation<ReplyMessage>> violations = validator.validate(message);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // отруйне повідомлення -> одразу в DLT
        }

        Optional<SagaMessageType> type = SagaMessageType.fromParticipantWire(message.eventType());
        if (type.isEmpty()) {
            log.info("Ignoring unsupported message type '{}' (topic={}, offset={})",
                    message.eventType(), record.topic(), record.offset());
            return;
        }

        HandleResult result = saga.handle(message.eventId(), message.transferId(), type.get(), message.reason());
        log.debug("{} {} for transfer {} -> {}", record.topic(), message.eventType(), message.transferId(), result);
    }
}
